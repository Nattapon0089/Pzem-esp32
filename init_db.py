import sqlite3
from pathlib import Path
from werkzeug.security import generate_password_hash

BASE_DIR = Path(__file__).parent

def init_users_db():
    DB = BASE_DIR / "users.db"
    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    # users
    cur.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE NOT NULL,
        password_hash TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'user',
        email TEXT,
        plant TEXT,
        firstname TEXT,
        lastname TEXT,
        position TEXT,
        section TEXT,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
    """)

    # ----- seed admin -----
    cur.execute("SELECT 1 FROM users WHERE username=?", ("admin",))
    if not cur.fetchone():
        cur.execute("""
            INSERT INTO users (username, password_hash, role, email, firstname, lastname)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            "admin",
            generate_password_hash("admin123"),
            "admin",
            "admin@company.com",
            "Admin", "Account"
        ))
        print("Created default admin / password: admin123")

    # ----- seed normal user -----
    cur.execute("SELECT 1 FROM users WHERE username=?", ("user",))
    if not cur.fetchone():
        cur.execute("""
            INSERT INTO users (username, password_hash, role, email, firstname, lastname)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            "user",
            generate_password_hash("user123"),
            "user",
            "user@company.com",
            "Normal", "User"
        ))
        print("Created default user / password: user123")

    conn.commit()
    conn.close()
    print("Users DB ready at:", DB)


def init_machine_db(machine_id: str):
    DB = BASE_DIR / f"readings_{machine_id}.db"
    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    # readings schema
    cur.execute("""
    CREATE TABLE IF NOT EXISTS readings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT,
        voltage REAL,
        current REAL,
        power REAL,
        energy_kwh REAL,
        frequency REAL,
        pf REAL
    )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_readings_ts ON readings(ts)")
    conn.commit()
    conn.close()
    print(f"Readings DB ready for {machine_id}: {DB}")


def main():
    # init users DB
    init_users_db()

    # init 23 machine DBs
    for i in range(1, 24):   # 1..23
        machine_id = f"MCC1-{i}"
        init_machine_db(machine_id)


if __name__ == "__main__":
    main()
