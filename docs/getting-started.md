# Getting Started

Welcome to **Relational**, a Javascript implementation of an in-memory relational database. This guide will help you get up and running in minutes.

## Installation

Relational requires **Node.js v24** or higher.

1. Clone the repository:
   ```bash
   git clone https://github.com/javichito/relational.git
   cd relational
   ```

2. Install dependencies:
   ```bash
   npm install
   ```

## Running the Server

You can start the database server using the following command:

```bash
# Start with default configuration (127.0.0.1:3003)
node index.js
```

### Custom Configuration

You can customize the host and port using environment variables:

```bash
PORT=4000 HOST=0.0.0.0 node index.js
```

| Variable | Default | Description |
| :--- | :--- | :--- |
| `HOST` | `127.0.0.1` | Server hostname |
| `PORT` | `3003` | Server port |
| `SOCKET_TIMEOUT_MS` | `30000` | Socket inactivity timeout |

## Basic Usage

Relational supports a subset of standard SQL. You can connect to the server using any TCP client (like `nc` or a custom script) and send SQL commands.

### Creating a Table
```sql
CREATE TABLE users (id INTEGER, name TEXT, active BOOLEAN);
```

### Inserting Data
```sql
INSERT INTO users VALUES (1, 'Alice', true);
INSERT INTO users VALUES (2, 'Bob', false);
```

### Querying Data
```sql
SELECT name FROM users WHERE active = true;
```

## Next Steps

Explore the detailed features of Relational:
- [Data Types](./DataTypes.md)
- [Constraints](./Constraints.md)
- [Indexes](./Indexes.md)
- [Statistics](./Statistics.md)
