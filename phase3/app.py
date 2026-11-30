import math
import re
from datetime import date, datetime, timedelta

import psycopg2
from flask import Flask, redirect, render_template, request, url_for

from config import DATASETS, PAGE_SIZE
from db import get_connection

app = Flask(__name__)

# Dropdown options are read from the database the first time a dataset is opened
# (a few seconds for the big tables) and then kept in memory.
_options_cache = {}


def get_options(cur, dataset_key):
    """Distinct values for every dropdown filter of a dataset."""
    if dataset_key not in _options_cache:
        ds = DATASETS[dataset_key]
        options = {}
        for f in ds["filters"]:
            if f["kind"] == "select":
                cur.execute(f"SELECT DISTINCT {f['column']} FROM {ds['table']} "
                            f"WHERE {f['column']} IS NOT NULL ORDER BY 1")
                options[f["name"]] = [row[0] for row in cur.fetchall()]
        _options_cache[dataset_key] = options
    return _options_cache[dataset_key]


def parse_date(text, label, errors):
    """Turn 2026-09-01 into a date, or record an error message."""
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        errors.append(f"{label} is not a valid date.")
        return None


@app.route("/")
def index():
    # Only dataset keys we defined are accepted, so the table name used in the SQL below
    # can never come from arbitrary user input.
    key = request.args.get("dataset", "unified")
    if key not in DATASETS:
        key = "unified"
    ds = DATASETS[key]

    # Page number from the URL (?page=2); anything that is not a whole number becomes 1
    page = request.args.get("page", 1, type=int)

    # ---- Build the WHERE clause from the filters the user filled in ----
    # Column names come from config.py; the values are passed as %s parameters,
    # so nothing the user types is ever pasted into the SQL text.
    errors, where, params, values = [], [], [], {}

    for f in ds["filters"]:
        value = request.args.get(f["name"], "").strip()
        values[f["name"]] = value
        if not value:
            continue
        if f["kind"] == "zip" and not re.fullmatch(r"\d{5}", value):
            errors.append("ZIP code must be exactly 5 digits, so it was not applied.")
            continue
        where.append(f"{f['column']} = %s")
        params.append(value)

    values["date_from"] = request.args.get("date_from", "").strip()
    values["date_to"] = request.args.get("date_to", "").strip()
    date_from = parse_date(values["date_from"], "The start date", errors)
    date_to = parse_date(values["date_to"], "The end date", errors)
    if date_from and date_to and date_from > date_to:
        errors.append("The start date is after the end date, so the dates were not applied.")
        date_from = date_to = None
    if date_from:
        where.append(f"{ds['date_column']} >= %s")
        params.append(date_from)
    if date_to and date_to < date.max:
        # "To" includes the whole end day: created before the start of the next day
        where.append(f"{ds['date_column']} < %s")
        params.append(date_to + timedelta(days=1))

    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    columns = ", ".join(ds["columns"])

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            options = get_options(cur, key)

            # How many requests match, to know how many pages exist
            cur.execute(f"SELECT COUNT(*) FROM {ds['table']}{where_sql}", params)
            total = cur.fetchone()[0]
            total_pages = max(1, math.ceil(total / PAGE_SIZE))
            page = min(max(page, 1), total_pages)

            # Fetch only the rows for this page, not the whole table
            sql = (f"SELECT {columns} FROM {ds['table']}{where_sql} "
                   f"ORDER BY {ds['order_by']} LIMIT %s OFFSET %s")
            cur.execute(sql, params + [PAGE_SIZE, (page - 1) * PAGE_SIZE])
            rows = cur.fetchall()
    finally:
        conn.close()

    first_row = (page - 1) * PAGE_SIZE + 1 if rows else 0
    last_row = first_row + len(rows) - 1 if rows else 0

    # Links keep the dataset and every filter, so paging does not lose them
    link_args = {"dataset": key}
    link_args.update({k: v for k, v in values.items() if v})
    prev_url = url_for("index", **link_args, page=page - 1) if page > 1 else None
    next_url = url_for("index", **link_args, page=page + 1) if page < total_pages else None
    clear_url = url_for("index", dataset=key)

    return render_template("index.html", datasets=DATASETS, selected=key,
                           filters=ds["filters"], options=options, values=values,
                           errors=errors, columns=ds["columns"], rows=rows, page=page,
                           total=total, total_pages=total_pages, first_row=first_row,
                           last_row=last_row, prev_url=prev_url, next_url=next_url,
                           clear_url=clear_url)


# ---------------------------------------------------------------------------
# Insert form: add a new service request to the unified table
# ---------------------------------------------------------------------------
FORM_FIELDS = ["created", "closed", "status", "request_type", "channel", "zip",
               "agency", "address", "latitude", "longitude"]

# The four standard status values already used in the unified table
STATUS_CHOICES = {"open": "Open", "closed": "Closed", "cancelled": "Cancelled", "other": "Other"}

INSERT_SQL = """
INSERT INTO unified (uid, source, id, created, closed, updated_date, status, status_detail,
                     request_type, request_type_original, channel, channel_original, zip, agency,
                     address, latitude, longitude, location, resolution_hours,
                     is_valid_resolution, is_suspected_duplicate)
VALUES (%(uid)s, 'WEB', %(id)s, %(created)s, %(closed)s, %(updated_date)s, %(status)s,
        %(status_detail)s, %(request_type)s, %(request_type)s, %(channel)s, %(channel)s,
        %(zip)s, %(agency)s, %(address)s, %(latitude)s, %(longitude)s, %(location)s,
        %(resolution_hours)s, %(is_valid_resolution)s, FALSE)
"""


def parse_datetime(text):
    """Read the value of a datetime-local input (2026-10-05T14:30); None if it is not valid."""
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.replace(tzinfo=None)


def validate_new_request(values, options):
    """Check the form values. Returns (record ready to insert, list of error messages)."""
    errors = []
    now = datetime.now()

    # Choices must come from the lists we offer, so the standardized columns stay clean
    if values["status"] not in STATUS_CHOICES:
        errors.append("Choose a status.")
    for field, label in (("request_type", "request type"), ("channel", "channel"),
                         ("agency", "agency")):
        if values[field] not in options[field]:
            errors.append(f"Choose a {label} from the list.")

    if not re.fullmatch(r"\d{5}", values["zip"]):
        errors.append("ZIP code is required and must be exactly 5 digits.")

    if not values["address"]:
        errors.append("Address is required.")
    elif len(values["address"]) > 200:
        errors.append("Address must be 200 characters or fewer.")

    # Dates: created is required; closed is optional and cannot come before created
    created = parse_datetime(values["created"]) if values["created"] else None
    if created is None:
        errors.append("Created date and time is required and must be a valid date.")
    elif created > now:
        errors.append("Created date and time cannot be in the future.")

    closed = None
    if values["closed"]:
        closed = parse_datetime(values["closed"])
        if closed is None:
            errors.append("Closed date and time is not a valid date.")
        elif closed > now:
            errors.append("Closed date and time cannot be in the future.")
        elif created is not None and closed < created:
            errors.append("Closed date and time cannot be before the created date and time.")
        if values["status"] not in ("closed", "cancelled"):
            errors.append("A closed date can only be set when the status is Closed or Cancelled.")

    # Coordinates: both or neither, within valid ranges
    latitude = longitude = None
    if values["latitude"] or values["longitude"]:
        try:
            latitude, longitude = float(values["latitude"]), float(values["longitude"])
            if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
                raise ValueError
        except ValueError:
            latitude = longitude = None
            errors.append("Latitude and longitude must both be numbers, "
                          "within -90 to 90 and -180 to 180.")

    record = {
        "created": created, "closed": closed,
        # last update: when it was closed, otherwise when it was created
        "updated_date": closed or created,
        "status": values["status"], "status_detail": STATUS_CHOICES.get(values["status"]),
        "request_type": values["request_type"], "channel": values["channel"],
        "zip": values["zip"], "agency": values["agency"], "address": values["address"],
        "latitude": latitude, "longitude": longitude,
        "location": f"POINT ({longitude} {latitude})" if latitude is not None else None,
        # derived like in Phase 1: hours from creation to closure, only when both exist
        "resolution_hours": round((closed - created).total_seconds() / 3600, 4)
                            if closed and created else None,
        "is_valid_resolution": bool(closed and created),
    }
    return record, errors


@app.route("/new", methods=["GET", "POST"])
def new_request():
    values = {name: "" for name in FORM_FIELDS}
    errors = []

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            options = get_options(cur, "unified")

            if request.method == "POST":
                values = {name: request.form.get(name, "").strip() for name in FORM_FIELDS}
                record, errors = validate_new_request(values, options)

                if not errors:
                    try:
                        # The sequence hands out a unique number, even for simultaneous submits
                        cur.execute("SELECT nextval('web_request_seq')")
                        number = cur.fetchone()[0]
                        record["id"] = str(number)
                        record["uid"] = f"WEB_{number}"
                        cur.execute(INSERT_SQL, record)
                        conn.commit()
                    except psycopg2.Error:
                        conn.rollback()
                        errors.append("The request could not be saved because of a database "
                                      "error. Nothing was added; please try again.")
                    else:
                        _options_cache.pop("unified", None)   # so the new "WEB" city is listed
                        # Redirect after saving, so refreshing the page cannot submit it twice
                        return redirect(url_for("new_request", saved=record["uid"]))
    finally:
        conn.close()

    return render_template(
        "new.html", options=options, status_choices=STATUS_CHOICES, values=values,
        errors=errors, saved=request.args.get("saved"),
        default_created=datetime.now().strftime("%Y-%m-%dT%H:%M"),
        view_url=url_for("index", dataset="unified", source="WEB"))


if __name__ == "__main__":
    app.run(debug=True)
