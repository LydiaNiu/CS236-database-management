# CS 236 Project — Phase 3: NYC & LA 311 Service Requests WebUI

**Team:** Lydia Niu, Jaime Valencia Lopez  
**Course:** CS 236: Database Management Systems (Fall 2026)

---

## Project Structure

```text
phase3/
├── app.py               # Flask routes (/ for browse/filter, /new for insert), validation, and SQL queries
├── config.py            # Dataset metadata, table/column mappings, filter definitions, and PAGE_SIZE (25)
├── db.py                # PostgreSQL connection handler (reads DB_PASSWORD from environment)
├── indexes.sql          # Optional indexes to optimize filtering and newest-first pagination
├── insert_setup.sql     # Creates the web_request_seq sequence for unique WEB_<id> keys
├── requirements.txt     # Python dependencies (flask, psycopg2-binary)
├── README.md            # Setup and execution instructions
└── templates/
    ├── index.html       # Dataset selector, dynamic filter bar, paginated results table
    └── new.html         # Form for inserting new service requests into the unified table
```

---

## Prerequisites

* **Docker** installed and running
* **Python 3.10+** installed
* **Phase 2 PostgreSQL Database:** Container `projectCS236` running PostgreSQL 16 on host port `8080` (`-p 8080:5432`) with user `admin`, database `cs236db`, and the `unified`, `nyc`, and `la` tables populated from Phase 2

---

## Setup & Run Instructions

### 1. Start Docker and the PostgreSQL Container
Ensure the Docker daemon is running, then start the existing container:
```bash
docker start projectCS236
```

*(If setting up a fresh container instead, start PostgreSQL on port `8080` and load the Phase 2 schema and data first:)*
```bash
docker run -d \
  --name projectCS236 \
  -e POSTGRES_USER=admin \
  -e POSTGRES_PASSWORD=<your_db_password> \
  -e POSTGRES_DB=cs236db \
  -p 8080:5432 \
  postgres:16
```

### 2. Apply the Phase 3 SQL Setup Scripts
From inside the `phase3/` directory, run `indexes.sql` and `insert_setup.sql` (creates the `web_request_seq` sequence) against `cs236db`:
```bash
cd phase3
docker exec -i projectCS236 psql -U admin -d cs236db < indexes.sql
docker exec -i projectCS236 psql -U admin -d cs236db < insert_setup.sql
```

### 3. Create a Virtual Environment and Install Dependencies
* **macOS / Linux:**
  ```bash
  python3 -m venv venv
  source venv/bin/activate
  pip install -r requirements.txt
  ```

* **Windows (PowerShell):**
  ```powershell
  python -m venv venv
  .\venv\Scripts\Activate.ps1
  pip install -r requirements.txt
  ```

### 4. Set the Database Password Environment Variable
Set `DB_PASSWORD` to match the `admin` password configured in your PostgreSQL container:
* **macOS / Linux:**
  ```bash
  export DB_PASSWORD=<your_db_password>