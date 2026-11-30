"""Settings for the three datasets the WebUI can show."""

PAGE_SIZE = 25

# One entry per dataset.
#   columns      the columns shown in the table (not every column of the table)
#   order_by     newest request first; the id at the end breaks ties
#   date_column  the column the "From" and "To" dates filter on
#   filters      the dropdown / text filters; "name" is the form field and URL parameter,
#                "column" is the table column it filters, "kind" is select or zip.
# Column names in the SQL always come from this file, never from the user.
DATASETS = {
    "unified": {
        "label": "Unified (NYC + LA)",
        "table": "unified",
        "order_by": "created DESC, uid",
        "date_column": "created",
        "columns": ["uid", "source", "created", "closed", "status", "request_type",
                    "channel", "zip", "agency", "address", "resolution_hours"],
        "filters": [
            {"name": "source", "label": "City", "column": "source", "kind": "select"},
            {"name": "status", "label": "Status", "column": "status", "kind": "select"},
            {"name": "request_type", "label": "Request type (standardized)",
             "column": "request_type", "kind": "select"},
            {"name": "request_type_original", "label": "Request type (original)",
             "column": "request_type_original", "kind": "select"},
            {"name": "channel", "label": "Channel", "column": "channel", "kind": "select"},
            {"name": "agency", "label": "Agency", "column": "agency", "kind": "select"},
            {"name": "zip", "label": "ZIP code", "column": "zip", "kind": "zip"},
        ],
    },
    "nyc": {
        "label": "NYC 311 (cleaned)",
        "table": "nyc",
        "order_by": "created_date DESC, unique_key",
        "date_column": "created_date",
        "columns": ["unique_key", "created_date", "closed_date", "cleaned_status",
                    "complaint_type", "descriptor", "open_data_channel_type",
                    "incident_zip", "agency", "incident_address", "borough",
                    "resolution_hours"],
        "filters": [
            {"name": "status", "label": "Status", "column": "cleaned_status", "kind": "select"},
            {"name": "request_type", "label": "Complaint type",
             "column": "complaint_type", "kind": "select"},
            {"name": "channel", "label": "Channel",
             "column": "open_data_channel_type", "kind": "select"},
            {"name": "agency", "label": "Agency", "column": "agency", "kind": "select"},
            {"name": "zip", "label": "ZIP code", "column": "incident_zip", "kind": "zip"},
        ],
    },
    "la": {
        "label": "LA MyLA311 (cleaned)",
        "table": "la",
        "order_by": "createddate DESC, srnumber",
        "date_column": "createddate",
        "columns": ["srnumber", "createddate", "closeddate", "cleaned_status",
                    "requesttype", "requestsource", "zipcode", "owner", "address",
                    "ncname", "resolution_hours"],
        "filters": [
            {"name": "status", "label": "Status", "column": "cleaned_status", "kind": "select"},
            {"name": "request_type", "label": "Request type",
             "column": "requesttype", "kind": "select"},
            {"name": "channel", "label": "Channel",
             "column": "requestsource", "kind": "select"},
            {"name": "agency", "label": "Agency (owner)", "column": "owner", "kind": "select"},
            {"name": "zip", "label": "ZIP code", "column": "zipcode", "kind": "zip"},
        ],
    },
}