# Data Types

PostgreSQL-compatible data types supported by this database.

## Numeric Types

| Type | Storage | Range | Description |
|------|---------|-------|-------------|
| `SMALLINT` | 2 bytes | -32768 to 32767 | Small integer |
| `INTEGER` / `INT` | 4 bytes | -2147483648 to 2147483647 | Standard integer |
| `BIGINT` | 8 bytes | -9223372036854775808 to 9223372036854775807 | Large integer |
| `NUMERIC` / `DECIMAL` | Variable | Arbitrary precision | Exact numeric |
| `REAL` | 4 bytes | ±3.4e38 (6 decimal digits) | Single precision float |
| `DOUBLE PRECISION` | 8 bytes | ±1.8e308 (15 decimal digits) | Double precision float |

## Character Types

| Type | Description |
|------|-------------|
| `TEXT` | Variable-length string (up to 16MB, out-of-line blob storage) |
| `VARCHAR(n)` / `CHARACTER VARYING(n)` | Variable-length string with limit |
| `CHAR(n)` / `CHARACTER(n)` / `BPCHAR(n)` | Fixed-length, blank-padded |

## Boolean Type

| Type | Values |
|------|--------|
| `BOOLEAN` | `TRUE`, `FALSE`, `NULL` |

## Date/Time Types

All date/time types use **ISO 8601 format exclusively** for unambiguous, sortable values.

| Type | Format | Example |
|------|--------|---------|
| `DATE` | `YYYY-MM-DD` | `2024-01-15` |
| `TIME` | `HH:MM:SS[.fraction]` | `14:30:00`, `09:15:30.123456` |
| `TIMESTAMP` | `YYYY-MM-DDTHH:MM:SS[.fraction]` | `2024-01-15T10:30:00` |
| `TIMESTAMPTZ` | `YYYY-MM-DDTHH:MM:SS[.fraction]Z` or `±HH:MM` | `2024-01-15T10:30:00+02:00` |
| `INTERVAL` | ISO 8601 duration | `P1Y2M3D`, `PT5H30M` |

### Aliases

- `TIMESTAMP WITH TIME ZONE` → `TIMESTAMPTZ`
- `TIMESTAMP WITHOUT TIME ZONE` → `TIMESTAMP`
- `TIME WITHOUT TIME ZONE` → `TIME`

### Notes

- **TIMESTAMPTZ** values are stored internally as UTC
- **INTERVAL** accepts PostgreSQL syntax (`'1 day 2 hours'`) and outputs ISO 8601 (`P1DT2H`)
- Precision specifiers (e.g., `TIMESTAMP(3)`) are not yet supported ([Issue #35](https://github.com/javichito/relational/issues/35))

### Intentionally Unsupported

Following modern best practices, these legacy features are **not** supported:

1. **`TIME WITH TIME ZONE`** - Architecturally flawed (time zones depend on dates for DST)
2. **Timezone abbreviations** (PST, EST) - Ambiguous; use IANA names (`America/New_York`)
3. **POSIX-style timezone specs** (PST8PDT) - Inverted sign convention causes confusion
4. **Special input strings** (`'yesterday'`, `'tomorrow'`, `'now'`) - Use explicit ISO 8601 values

## SQL Syntax Examples

```sql
-- Create table with date/time columns
CREATE TABLE events (
    event_date DATE,
    event_time TIME,
    created_at TIMESTAMP,
    scheduled_at TIMESTAMPTZ,
    duration INTERVAL
);

-- Insert with typed literals
INSERT INTO events VALUES (
    DATE '2024-06-15',
    TIME '14:30:00',
    TIMESTAMP '2024-06-15 10:30:00',
    TIMESTAMPTZ '2024-06-15T10:30:00+02:00',
    INTERVAL '2 hours 30 minutes'
);

-- Insert with string values (auto-parsed)
INSERT INTO events (event_date) VALUES ('2024-06-15');

-- Query with comparisons
SELECT * FROM events WHERE event_date > DATE '2024-01-01';

-- Order by temporal columns
SELECT * FROM events ORDER BY created_at DESC;
```
