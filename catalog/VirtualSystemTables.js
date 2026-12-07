import { ColumnDescriptor, computeAttTypmod, formatDefaultExpr } from './ColumnDescriptor.js';
import { formatCreateIndexDefSql, getIndexIndoptionArray } from './IndexDescriptor.js';
import { TableDescriptor } from './TableDescriptor.js';
import { SchemaDescriptor } from './SchemaDescriptor.js';
import { GUC_DEFINITIONS, defaultGucRegistry } from '../execution-engine/GucRegistry.js';
import { TimestampTZValue, ArrayValue } from '../execution-engine/ValueUtils.js';
import { getCurrentUser, getEffectiveRoles, isSuperuser } from '../execution-engine/AccessControl.js';
import {
    PG_CATALOG_OID,
    INFORMATION_SCHEMA_OID,
    BTREE_AM_OID,
    POSTGRES_ROLE_OID,
    DEFAULT_COLLATION_OID,
    C_COLLATION_OID,
    POSIX_COLLATION_OID,
    DEFAULT_TABLESPACE_OID,
    GLOBAL_TABLESPACE_OID,
    DATABASE_OID_BASE,
    BUILTIN_TYPE_OIDS,
    VIRTUAL_TABLE_OIDS,
    getSyntheticPkIndexOid,
    getTableOidFromSyntheticPkIndexOid,
    getConstraintOid,
    getAttrdefOid,
    getSequenceOid
} from './oid.js';

const BUILTIN_TYPE_METADATA = Object.freeze([
    { oid: BUILTIN_TYPE_OIDS.BOOLEAN,          typname: 'bool',        typlen: 1,  typcategory: 'B', typelem: 0, typarray: BUILTIN_TYPE_OIDS.BOOLEAN_ARRAY, sqlNames: ['BOOLEAN', 'BOOL'] },
    { oid: BUILTIN_TYPE_OIDS.BYTEA,            typname: 'bytea',       typlen: -1, typcategory: 'U', typelem: 0, typarray: BUILTIN_TYPE_OIDS.BYTEA_ARRAY, sqlNames: ['BYTEA'] },
    { oid: BUILTIN_TYPE_OIDS.BIGINT,           typname: 'int8',        typlen: 8,  typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.BIGINT_ARRAY, sqlNames: ['BIGINT', 'INT8'] },
    { oid: BUILTIN_TYPE_OIDS.SMALLINT,         typname: 'int2',        typlen: 2,  typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.SMALLINT_ARRAY, sqlNames: ['SMALLINT', 'INT2'] },
    { oid: BUILTIN_TYPE_OIDS.INTEGER,          typname: 'int4',        typlen: 4,  typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.INTEGER_ARRAY, sqlNames: ['INTEGER', 'INT', 'INT4'] },
    { oid: BUILTIN_TYPE_OIDS.TEXT,             typname: 'text',        typlen: -1, typcategory: 'S', typelem: 0, typarray: BUILTIN_TYPE_OIDS.TEXT_ARRAY, sqlNames: ['TEXT', 'STRING'] },
    { oid: BUILTIN_TYPE_OIDS.JSON,             typname: 'json',        typlen: -1, typcategory: 'U', typelem: 0, typarray: BUILTIN_TYPE_OIDS.JSON_ARRAY, sqlNames: ['JSON'] },
    { oid: BUILTIN_TYPE_OIDS.REAL,             typname: 'float4',      typlen: 4,  typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.REAL_ARRAY, sqlNames: ['REAL', 'FLOAT4'] },
    { oid: BUILTIN_TYPE_OIDS.DOUBLE_PRECISION, typname: 'float8',      typlen: 8,  typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.DOUBLE_PRECISION_ARRAY, sqlNames: ['DOUBLE PRECISION', 'FLOAT8', 'FLOAT', 'DOUBLE'] },
    { oid: BUILTIN_TYPE_OIDS.CHAR,             typname: 'bpchar',      typlen: -1, typcategory: 'S', typelem: 0, typarray: BUILTIN_TYPE_OIDS.CHAR_ARRAY, sqlNames: ['CHAR', 'BPCHAR', 'CHARACTER'] },
    { oid: BUILTIN_TYPE_OIDS.VARCHAR,          typname: 'varchar',     typlen: -1, typcategory: 'S', typelem: 0, typarray: BUILTIN_TYPE_OIDS.VARCHAR_ARRAY, sqlNames: ['VARCHAR', 'CHARACTER VARYING'] },
    { oid: BUILTIN_TYPE_OIDS.DATE,             typname: 'date',        typlen: 4,  typcategory: 'D', typelem: 0, typarray: BUILTIN_TYPE_OIDS.DATE_ARRAY, sqlNames: ['DATE'] },
    { oid: BUILTIN_TYPE_OIDS.TIME,             typname: 'time',        typlen: 8,  typcategory: 'D', typelem: 0, typarray: BUILTIN_TYPE_OIDS.TIME_ARRAY, sqlNames: ['TIME'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMP,        typname: 'timestamp',   typlen: 8,  typcategory: 'D', typelem: 0, typarray: BUILTIN_TYPE_OIDS.TIMESTAMP_ARRAY, sqlNames: ['TIMESTAMP'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMPTZ,      typname: 'timestamptz', typlen: 8,  typcategory: 'D', typelem: 0, typarray: BUILTIN_TYPE_OIDS.TIMESTAMPTZ_ARRAY, sqlNames: ['TIMESTAMPTZ'] },
    { oid: BUILTIN_TYPE_OIDS.INTERVAL,         typname: 'interval',    typlen: 16, typcategory: 'T', typelem: 0, typarray: BUILTIN_TYPE_OIDS.INTERVAL_ARRAY, sqlNames: ['INTERVAL'] },
    { oid: BUILTIN_TYPE_OIDS.NUMERIC,          typname: 'numeric',     typlen: -1, typcategory: 'N', typelem: 0, typarray: BUILTIN_TYPE_OIDS.NUMERIC_ARRAY, sqlNames: ['NUMERIC', 'DECIMAL'] },
    { oid: BUILTIN_TYPE_OIDS.UUID,             typname: 'uuid',        typlen: 16, typcategory: 'U', typelem: 0, typarray: BUILTIN_TYPE_OIDS.UUID_ARRAY, sqlNames: ['UUID'] },
    { oid: BUILTIN_TYPE_OIDS.JSONB,            typname: 'jsonb',       typlen: -1, typcategory: 'U', typelem: 0, typarray: BUILTIN_TYPE_OIDS.JSONB_ARRAY, sqlNames: ['JSONB'] },
    { oid: BUILTIN_TYPE_OIDS.INTEGER_ARRAY,    typname: '_int4',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.INTEGER, typarray: 0, sqlNames: ['INTEGER[]', 'INT[]', 'INT4[]'] },
    { oid: BUILTIN_TYPE_OIDS.BIGINT_ARRAY,     typname: '_int8',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.BIGINT, typarray: 0, sqlNames: ['BIGINT[]', 'INT8[]'] },
    { oid: BUILTIN_TYPE_OIDS.SMALLINT_ARRAY,   typname: '_int2',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.SMALLINT, typarray: 0, sqlNames: ['SMALLINT[]', 'INT2[]'] },
    { oid: BUILTIN_TYPE_OIDS.TEXT_ARRAY,       typname: '_text',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.TEXT, typarray: 0, sqlNames: ['TEXT[]', 'STRING[]'] },
    { oid: BUILTIN_TYPE_OIDS.VARCHAR_ARRAY,    typname: '_varchar',    typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.VARCHAR, typarray: 0, sqlNames: ['VARCHAR[]', 'CHARACTER VARYING[]'] },
    { oid: BUILTIN_TYPE_OIDS.CHAR_ARRAY,       typname: '_bpchar',     typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.CHAR, typarray: 0, sqlNames: ['CHAR[]', 'BPCHAR[]', 'CHARACTER[]'] },
    { oid: BUILTIN_TYPE_OIDS.BOOLEAN_ARRAY,    typname: '_bool',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.BOOLEAN, typarray: 0, sqlNames: ['BOOLEAN[]', 'BOOL[]'] },
    { oid: BUILTIN_TYPE_OIDS.BYTEA_ARRAY,      typname: '_bytea',      typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.BYTEA, typarray: 0, sqlNames: ['BYTEA[]'] },
    { oid: BUILTIN_TYPE_OIDS.UUID_ARRAY,       typname: '_uuid',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.UUID, typarray: 0, sqlNames: ['UUID[]'] },
    { oid: BUILTIN_TYPE_OIDS.JSON_ARRAY,       typname: '_json',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.JSON, typarray: 0, sqlNames: ['JSON[]'] },
    { oid: BUILTIN_TYPE_OIDS.JSONB_ARRAY,      typname: '_jsonb',      typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.JSONB, typarray: 0, sqlNames: ['JSONB[]'] },
    { oid: BUILTIN_TYPE_OIDS.NUMERIC_ARRAY,    typname: '_numeric',    typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.NUMERIC, typarray: 0, sqlNames: ['NUMERIC[]', 'DECIMAL[]'] },
    { oid: BUILTIN_TYPE_OIDS.REAL_ARRAY,       typname: '_float4',     typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.REAL, typarray: 0, sqlNames: ['REAL[]', 'FLOAT4[]'] },
    { oid: BUILTIN_TYPE_OIDS.DOUBLE_PRECISION_ARRAY, typname: '_float8', typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.DOUBLE_PRECISION, typarray: 0, sqlNames: ['DOUBLE PRECISION[]', 'FLOAT8[]', 'FLOAT[]', 'DOUBLE[]'] },
    { oid: BUILTIN_TYPE_OIDS.DATE_ARRAY,       typname: '_date',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.DATE, typarray: 0, sqlNames: ['DATE[]'] },
    { oid: BUILTIN_TYPE_OIDS.TIME_ARRAY,       typname: '_time',       typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.TIME, typarray: 0, sqlNames: ['TIME[]'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMP_ARRAY,  typname: '_timestamp',  typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.TIMESTAMP, typarray: 0, sqlNames: ['TIMESTAMP[]'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMPTZ_ARRAY, typname: '_timestamptz', typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.TIMESTAMPTZ, typarray: 0, sqlNames: ['TIMESTAMPTZ[]'] },
    { oid: BUILTIN_TYPE_OIDS.INTERVAL_ARRAY,   typname: '_interval',   typlen: -1, typcategory: 'A', typelem: BUILTIN_TYPE_OIDS.INTERVAL, typarray: 0, sqlNames: ['INTERVAL[]'] }
]);

const SQL_TYPE_TO_PG_META = new Map();
const OID_TO_PG_META = new Map();
for (const entry of BUILTIN_TYPE_METADATA) {
    OID_TO_PG_META.set(entry.oid, entry);
    for (const sqlName of entry.sqlNames) {
        SQL_TYPE_TO_PG_META.set(sqlName, entry);
    }
}
const DEFAULT_PG_TYPE_META = BUILTIN_TYPE_METADATA.find(t => t.oid === BUILTIN_TYPE_OIDS.TEXT);

const STATIC_PG_PROCS = Object.freeze([
    { oid: 10001, proname: 'count', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '' },
    { oid: 10002, proname: 'sum', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10003, proname: 'avg', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10004, proname: 'min', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10005, proname: 'max', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10006, proname: 'version', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10007, proname: 'current_database', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10008, proname: 'current_schema', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10009, proname: 'current_schemas', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT_ARRAY, proargtypes: '16' },
    { oid: 10010, proname: 'current_setting', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '25' },
    { oid: 10011, proname: 'now', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TIMESTAMPTZ, proargtypes: '' },
    { oid: 10012, proname: 'format_type', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23 23' },
    { oid: 10013, proname: 'pg_get_expr', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '25 23' },
    { oid: 10014, proname: 'pg_get_indexdef', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23' },
    { oid: 10015, proname: 'pg_get_constraintdef', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23' },
    { oid: 10016, proname: 'pg_get_viewdef', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23' },
    { oid: 10017, proname: 'pg_get_userbyid', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23' },
    { oid: 10018, proname: 'pg_get_serial_sequence', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '25 25' },
    { oid: 10019, proname: 'pg_table_is_visible', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '23' },
    { oid: 10020, proname: 'obj_description', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23 25' },
    { oid: 10021, proname: 'col_description', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '23 23' },
    { oid: 10022, proname: 'pg_relation_size', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '25' },
    { oid: 10023, proname: 'pg_total_relation_size', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '25' },
    { oid: 10024, proname: 'pg_backend_pid', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.INTEGER, proargtypes: '' },
    { oid: 10025, proname: 'pg_cancel_backend', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '23' },
    { oid: 10026, proname: 'pg_terminate_backend', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '23' },
    { oid: 10027, proname: 'pg_advisory_lock', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '20' },
    { oid: 10028, proname: 'pg_advisory_lock_shared', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '20' },
    { oid: 10029, proname: 'pg_try_advisory_lock', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10030, proname: 'pg_try_advisory_lock_shared', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10031, proname: 'pg_advisory_unlock', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10032, proname: 'pg_advisory_unlock_shared', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10033, proname: 'pg_advisory_unlock_all', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10034, proname: 'pg_advisory_xact_lock', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '20' },
    { oid: 10035, proname: 'pg_advisory_xact_lock_shared', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '20' },
    { oid: 10036, proname: 'pg_try_advisory_xact_lock', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10037, proname: 'pg_try_advisory_xact_lock_shared', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '20' },
    { oid: 10038, proname: 'nextval', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '25' },
    { oid: 10039, proname: 'currval', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '25' },
    { oid: 10040, proname: 'setval', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '25 20' },
    { oid: 10041, proname: 'gen_random_uuid', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.UUID, proargtypes: '' },
    { oid: 10042, proname: 'unnest', prokind: 'f', proretset: true, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '1009' },
    { oid: 10043, proname: 'generate_series', prokind: 'f', proretset: true, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.INTEGER, proargtypes: '23 23' },
    { oid: 10044, proname: 'generate_series', prokind: 'f', proretset: true, pronargs: 3, prorettype: BUILTIN_TYPE_OIDS.TIMESTAMP, proargtypes: '1114 1114 1186' },
    { oid: 10045, proname: 'pg_is_in_recovery', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '' },
    { oid: 10046, proname: 'pg_current_wal_lsn', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '' },
    { oid: 10047, proname: 'pg_reload_conf', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '' },
    { oid: 10048, proname: 'pg_sleep', prokind: 'f', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '701' },
    { oid: 10049, proname: 'string_agg', prokind: 'a', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '25 25' },
    { oid: 10050, proname: 'array_agg', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.TEXT_ARRAY, proargtypes: '' },
    { oid: 10051, proname: 'json_agg', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.JSON, proargtypes: '' },
    { oid: 10052, proname: 'jsonb_agg', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.JSONB, proargtypes: '' },
    { oid: 10053, proname: 'json_object_agg', prokind: 'a', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.JSON, proargtypes: '25 25' },
    { oid: 10054, proname: 'jsonb_object_agg', prokind: 'a', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.JSONB, proargtypes: '25 25' },
    { oid: 10055, proname: 'bool_and', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '16' },
    { oid: 10056, proname: 'every', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '16' },
    { oid: 10057, proname: 'bool_or', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.BOOLEAN, proargtypes: '16' },
    { oid: 10058, proname: 'stddev', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10059, proname: 'stddev_samp', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10060, proname: 'stddev_pop', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10061, proname: 'variance', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10062, proname: 'var_samp', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10063, proname: 'var_pop', prokind: 'a', proretset: false, pronargs: 1, prorettype: BUILTIN_TYPE_OIDS.NUMERIC, proargtypes: '1700' },
    { oid: 10064, proname: 'lastval', prokind: 'f', proretset: false, pronargs: 0, prorettype: BUILTIN_TYPE_OIDS.BIGINT, proargtypes: '' },
    { oid: 10065, proname: 'pg_notify', prokind: 'f', proretset: false, pronargs: 2, prorettype: BUILTIN_TYPE_OIDS.TEXT, proargtypes: '25 25' }
]);

const STATIC_PG_COLLATIONS = Object.freeze([
    [DEFAULT_COLLATION_OID, 'default', PG_CATALOG_OID, POSTGRES_ROLE_OID, 'd', true, -1, null, null],
    [C_COLLATION_OID, 'C', PG_CATALOG_OID, POSTGRES_ROLE_OID, 'c', true, -1, 'C', 'C'],
    [POSIX_COLLATION_OID, 'POSIX', PG_CATALOG_OID, POSTGRES_ROLE_OID, 'c', true, -1, 'POSIX', 'POSIX']
]);

const STATIC_PG_TABLESPACES = Object.freeze([
    [DEFAULT_TABLESPACE_OID, 'pg_default', POSTGRES_ROLE_OID, null, null],
    [GLOBAL_TABLESPACE_OID, 'pg_global', POSTGRES_ROLE_OID, null, null]
]);

const STATIC_PG_SETTINGS = Object.freeze([
    {
        name: 'block_size',
        setting: '8192',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the size of a disk block.',
        context: 'internal',
        vartype: 'integer',
        source: 'default'
    },
    {
        name: 'lc_collate',
        setting: 'C',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the collation order locale.',
        context: 'internal',
        vartype: 'string',
        source: 'default'
    },
    {
        name: 'lc_ctype',
        setting: 'C',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the character classification and case conversion locale.',
        context: 'internal',
        vartype: 'string',
        source: 'default'
    },
    {
        name: 'max_identifier_length',
        setting: '63',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the maximum identifier length.',
        context: 'internal',
        vartype: 'integer',
        source: 'default'
    },
    {
        name: 'max_index_keys',
        setting: '32',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the maximum number of index keys.',
        context: 'internal',
        vartype: 'integer',
        source: 'default'
    },
    {
        name: 'server_version_num',
        setting: '150000',
        unit: null,
        category: 'Preset Options',
        short_desc: 'Shows the server version as an integer.',
        context: 'internal',
        vartype: 'integer',
        source: 'default'
    }
]);

const FK_ACTION_TO_PG_CODE = Object.freeze({
    'NO ACTION': 'a',
    'RESTRICT': 'r',
    'CASCADE': 'c',
    'SET NULL': 'n',
    'SET DEFAULT': 'd'
});

/**
 * Look up PostgreSQL built-in type metadata (`oid`, `typname`, `typlen`, `typcategory`, `typelem`, `typarray`)
 * for an internal SQL type name.
 * @param {string|null|undefined} sqlType - Internal SQL type name (e.g. 'INTEGER', 'VARCHAR')
 * @returns {{ oid: number, typname: string, typlen: number, typcategory: string, typelem: number, typarray: number }}
 */
export function getPgTypeMeta(sqlType) {
    if (!sqlType) return DEFAULT_PG_TYPE_META;
    return SQL_TYPE_TO_PG_META.get(String(sqlType).toUpperCase()) ?? DEFAULT_PG_TYPE_META;
}

/**
 * Look up PostgreSQL built-in type metadata by OID, or return null if unknown.
 * @param {number} oid - PostgreSQL type OID
 * @returns {{ oid: number, typname: string, typlen: number, typcategory: string, typelem: number, typarray: number }|null}
 */
export function getPgTypeMetaByOid(oid) {
    return OID_TO_PG_META.get(oid) ?? null;
}

const VIRTUAL_SCHEMA_DEFS = [
    {
        name: 'pg_catalog',
        oid: PG_CATALOG_OID,
        tables: [
            {
                name: 'pg_namespace',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_namespace'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'nspname', dataType: 'TEXT', notNull: true },
                    { name: 'nspowner', dataType: 'INTEGER', notNull: true },
                    { name: 'nspacl', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_class',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_class'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'relnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'relkind', dataType: 'TEXT', notNull: true },
                    { name: 'reltuples', dataType: 'INTEGER', notNull: true },
                    { name: 'relnatts', dataType: 'INTEGER', notNull: true },
                    { name: 'relhasindex', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relispopulated', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relpersistence', dataType: 'TEXT', notNull: true },
                    { name: 'relowner', dataType: 'INTEGER', notNull: true },
                    { name: 'relam', dataType: 'INTEGER', notNull: true },
                    { name: 'relpages', dataType: 'INTEGER', notNull: true },
                    { name: 'relchecks', dataType: 'SMALLINT', notNull: true },
                    { name: 'relhastriggers', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relhasrules', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relrowsecurity', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relispartition', dataType: 'BOOLEAN', notNull: true },
                    { name: 'reloptions', dataType: 'TEXT[]' },
                    { name: 'relacl', dataType: 'TEXT[]' },
                    { name: 'reltablespace', dataType: 'INTEGER', notNull: true },
                    { name: 'reltype', dataType: 'INTEGER', notNull: true }
                ]
            },
            {
                name: 'pg_attribute',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_attribute'],
                columns: [
                    { name: 'attrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'attname', dataType: 'TEXT', notNull: true },
                    { name: 'atttypid', dataType: 'INTEGER', notNull: true },
                    { name: 'attlen', dataType: 'INTEGER', notNull: true },
                    { name: 'attnum', dataType: 'INTEGER', notNull: true },
                    { name: 'atttypmod', dataType: 'INTEGER', notNull: true },
                    { name: 'attnotnull', dataType: 'BOOLEAN', notNull: true },
                    { name: 'atthasdef', dataType: 'BOOLEAN', notNull: true },
                    { name: 'attisdropped', dataType: 'BOOLEAN', notNull: true },
                    { name: 'attidentity', dataType: 'TEXT', notNull: true },
                    { name: 'attgenerated', dataType: 'TEXT', notNull: true },
                    { name: 'attcollation', dataType: 'INTEGER', notNull: true },
                    { name: 'attndims', dataType: 'SMALLINT', notNull: true }
                ]
            },
            {
                name: 'pg_tables',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_tables'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'tablename', dataType: 'TEXT', notNull: true },
                    { name: 'tableowner', dataType: 'TEXT', notNull: true },
                    { name: 'tablespace', dataType: 'TEXT' },
                    { name: 'hasindexes', dataType: 'BOOLEAN', notNull: true },
                    { name: 'hasrules', dataType: 'BOOLEAN', notNull: true },
                    { name: 'hastriggers', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rowsecurity', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_indexes',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_indexes'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'tablename', dataType: 'TEXT', notNull: true },
                    { name: 'indexname', dataType: 'TEXT', notNull: true },
                    { name: 'tablespace', dataType: 'TEXT' },
                    { name: 'indexdef', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_index',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_index'],
                columns: [
                    { name: 'indexrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'indrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'indnatts', dataType: 'INTEGER', notNull: true },
                    { name: 'indnkeyatts', dataType: 'INTEGER', notNull: true },
                    { name: 'indisunique', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indisprimary', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indisvalid', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indkey', dataType: 'SMALLINT[]', notNull: true },
                    { name: 'indisclustered', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indoption', dataType: 'SMALLINT[]', notNull: true }
                ]
            },
            {
                name: 'pg_type',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_type'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'typname', dataType: 'TEXT', notNull: true },
                    { name: 'typnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'typlen', dataType: 'INTEGER', notNull: true },
                    { name: 'typtype', dataType: 'TEXT', notNull: true },
                    { name: 'typcategory', dataType: 'TEXT', notNull: true },
                    { name: 'typisdefined', dataType: 'BOOLEAN', notNull: true },
                    { name: 'typdelim', dataType: 'TEXT', notNull: true },
                    { name: 'typbasetype', dataType: 'INTEGER', notNull: true },
                    { name: 'typrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'typelem', dataType: 'INTEGER', notNull: true },
                    { name: 'typarray', dataType: 'INTEGER', notNull: true },
                    { name: 'typtypmod', dataType: 'INTEGER', notNull: true },
                    { name: 'typnotnull', dataType: 'BOOLEAN', notNull: true },
                    { name: 'typdefault', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_settings',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_settings'],
                columns: [
                    { name: 'name', dataType: 'TEXT', notNull: true },
                    { name: 'setting', dataType: 'TEXT', notNull: true },
                    { name: 'unit', dataType: 'TEXT' },
                    { name: 'category', dataType: 'TEXT', notNull: true },
                    { name: 'short_desc', dataType: 'TEXT', notNull: true },
                    { name: 'context', dataType: 'TEXT', notNull: true },
                    { name: 'vartype', dataType: 'TEXT', notNull: true },
                    { name: 'source', dataType: 'TEXT', notNull: true },
                    { name: 'boot_val', dataType: 'TEXT' },
                    { name: 'reset_val', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_constraint',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_constraint'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'conname', dataType: 'TEXT', notNull: true },
                    { name: 'connamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'contype', dataType: 'TEXT', notNull: true },
                    { name: 'condeferrable', dataType: 'BOOLEAN', notNull: true },
                    { name: 'condeferred', dataType: 'BOOLEAN', notNull: true },
                    { name: 'convalidated', dataType: 'BOOLEAN', notNull: true },
                    { name: 'conrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'conindid', dataType: 'INTEGER', notNull: true },
                    { name: 'confrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'confupdtype', dataType: 'TEXT', notNull: true },
                    { name: 'confdeltype', dataType: 'TEXT', notNull: true },
                    { name: 'confmatchtype', dataType: 'TEXT', notNull: true },
                    { name: 'conkey', dataType: 'SMALLINT[]' },
                    { name: 'confkey', dataType: 'SMALLINT[]' }
                ]
            },
            {
                name: 'pg_attrdef',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_attrdef'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'adrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'adnum', dataType: 'INTEGER', notNull: true },
                    { name: 'adbin', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_description',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_description'],
                columns: [
                    { name: 'objoid', dataType: 'INTEGER', notNull: true },
                    { name: 'classoid', dataType: 'INTEGER', notNull: true },
                    { name: 'objsubid', dataType: 'INTEGER', notNull: true },
                    { name: 'description', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_am',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_am'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'amname', dataType: 'TEXT', notNull: true },
                    { name: 'amtype', dataType: 'TEXT', notNull: true },
                    { name: 'amcanorder', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_database',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_database'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'datname', dataType: 'TEXT', notNull: true },
                    { name: 'datdba', dataType: 'INTEGER', notNull: true },
                    { name: 'encoding', dataType: 'INTEGER', notNull: true },
                    { name: 'datcollate', dataType: 'TEXT', notNull: true },
                    { name: 'datctype', dataType: 'TEXT', notNull: true },
                    { name: 'datistemplate', dataType: 'BOOLEAN', notNull: true },
                    { name: 'datallowconn', dataType: 'BOOLEAN', notNull: true },
                    { name: 'datconnlimit', dataType: 'INTEGER', notNull: true }
                ]
            },
            {
                name: 'pg_roles',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_roles'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'rolname', dataType: 'TEXT', notNull: true },
                    { name: 'rolsuper', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolinherit', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolcreaterole', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolcreatedb', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolcanlogin', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolreplication', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rolconnlimit', dataType: 'INTEGER', notNull: true },
                    { name: 'rolbypassrls', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_user',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_user'],
                columns: [
                    { name: 'usename', dataType: 'TEXT', notNull: true },
                    { name: 'usesysid', dataType: 'INTEGER', notNull: true },
                    { name: 'usecreatedb', dataType: 'BOOLEAN', notNull: true },
                    { name: 'usesuper', dataType: 'BOOLEAN', notNull: true },
                    { name: 'userepl', dataType: 'BOOLEAN', notNull: true },
                    { name: 'usebypassrls', dataType: 'BOOLEAN', notNull: true },
                    { name: 'passwd', dataType: 'TEXT' },
                    { name: 'valuntil', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_stat_archiver',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_archiver'],
                columns: [
                    { name: 'archived_count', dataType: 'BIGINT', notNull: true },
                    { name: 'last_archived_wal', dataType: 'TEXT' },
                    { name: 'last_archived_time', dataType: 'TIMESTAMPTZ' },
                    { name: 'failed_count', dataType: 'BIGINT', notNull: true },
                    { name: 'last_failed_wal', dataType: 'TEXT' },
                    { name: 'last_failed_time', dataType: 'TIMESTAMPTZ' },
                    { name: 'stats_reset', dataType: 'TIMESTAMPTZ' }
                ]
            },
            {
                name: 'pg_stat_bgwriter',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_bgwriter'],
                columns: [
                    { name: 'checkpoints_timed', dataType: 'BIGINT', notNull: true },
                    { name: 'checkpoints_req', dataType: 'BIGINT', notNull: true },
                    { name: 'checkpoint_write_time', dataType: 'DOUBLE PRECISION', notNull: true },
                    { name: 'checkpoint_sync_time', dataType: 'DOUBLE PRECISION', notNull: true },
                    { name: 'buffers_checkpoint', dataType: 'BIGINT', notNull: true },
                    { name: 'buffers_clean', dataType: 'BIGINT', notNull: true },
                    { name: 'maxwritten_clean', dataType: 'BIGINT', notNull: true },
                    { name: 'buffers_backend', dataType: 'BIGINT', notNull: true },
                    { name: 'buffers_backend_fsync', dataType: 'BIGINT', notNull: true },
                    { name: 'buffers_alloc', dataType: 'BIGINT', notNull: true },
                    { name: 'stats_reset', dataType: 'TIMESTAMPTZ' }
                ]
            },
            {
                name: 'pg_stat_database',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_database'],
                columns: [
                    { name: 'datid', dataType: 'INTEGER', notNull: true },
                    { name: 'datname', dataType: 'TEXT', notNull: true },
                    { name: 'numbackends', dataType: 'INTEGER', notNull: true },
                    { name: 'xact_commit', dataType: 'BIGINT', notNull: true },
                    { name: 'xact_rollback', dataType: 'BIGINT', notNull: true },
                    { name: 'blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'blks_hit', dataType: 'BIGINT', notNull: true },
                    { name: 'tup_returned', dataType: 'BIGINT', notNull: true },
                    { name: 'tup_fetched', dataType: 'BIGINT', notNull: true },
                    { name: 'tup_inserted', dataType: 'BIGINT', notNull: true },
                    { name: 'tup_updated', dataType: 'BIGINT', notNull: true },
                    { name: 'tup_deleted', dataType: 'BIGINT', notNull: true },
                    { name: 'conflicts', dataType: 'BIGINT', notNull: true },
                    { name: 'temp_files', dataType: 'BIGINT', notNull: true },
                    { name: 'temp_bytes', dataType: 'BIGINT', notNull: true },
                    { name: 'deadlocks', dataType: 'BIGINT', notNull: true },
                    { name: 'blk_read_time', dataType: 'DOUBLE PRECISION', notNull: true },
                    { name: 'blk_write_time', dataType: 'DOUBLE PRECISION', notNull: true },
                    { name: 'stats_reset', dataType: 'TIMESTAMPTZ' }
                ]
            },
            {
                name: 'pg_stat_database_conflicts',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_database_conflicts'],
                columns: [
                    { name: 'datid', dataType: 'INTEGER', notNull: true },
                    { name: 'datname', dataType: 'TEXT', notNull: true },
                    { name: 'confl_tablespace', dataType: 'BIGINT', notNull: true },
                    { name: 'confl_lock', dataType: 'BIGINT', notNull: true },
                    { name: 'confl_snapshot', dataType: 'BIGINT', notNull: true },
                    { name: 'confl_bufferpin', dataType: 'BIGINT', notNull: true },
                    { name: 'confl_deadlock', dataType: 'BIGINT', notNull: true }
                ]
            },
            {
                name: 'pg_stat_user_tables',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_user_tables'],
                columns: [
                    { name: 'relid', dataType: 'INTEGER', notNull: true },
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'seq_scan', dataType: 'BIGINT', notNull: true },
                    { name: 'seq_tup_read', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_scan', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_tup_fetch', dataType: 'BIGINT', notNull: true },
                    { name: 'n_tup_ins', dataType: 'BIGINT', notNull: true },
                    { name: 'n_tup_upd', dataType: 'BIGINT', notNull: true },
                    { name: 'n_tup_del', dataType: 'BIGINT', notNull: true },
                    { name: 'n_tup_hot_upd', dataType: 'BIGINT', notNull: true },
                    { name: 'n_live_tup', dataType: 'BIGINT', notNull: true },
                    { name: 'n_dead_tup', dataType: 'BIGINT', notNull: true },
                    { name: 'n_mod_since_analyze', dataType: 'BIGINT', notNull: true },
                    { name: 'last_vacuum', dataType: 'TIMESTAMPTZ' },
                    { name: 'last_autovacuum', dataType: 'TIMESTAMPTZ' },
                    { name: 'last_analyze', dataType: 'TIMESTAMPTZ' },
                    { name: 'last_autoanalyze', dataType: 'TIMESTAMPTZ' },
                    { name: 'vacuum_count', dataType: 'BIGINT', notNull: true },
                    { name: 'autovacuum_count', dataType: 'BIGINT', notNull: true },
                    { name: 'analyze_count', dataType: 'BIGINT', notNull: true },
                    { name: 'autoanalyze_count', dataType: 'BIGINT', notNull: true }
                ]
            },
            {
                name: 'pg_statio_user_tables',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_statio_user_tables'],
                columns: [
                    { name: 'relid', dataType: 'INTEGER', notNull: true },
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'heap_blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'heap_blks_hit', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_blks_hit', dataType: 'BIGINT', notNull: true },
                    { name: 'toast_blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'toast_blks_hit', dataType: 'BIGINT', notNull: true },
                    { name: 'tidx_blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'tidx_blks_hit', dataType: 'BIGINT', notNull: true }
                ]
            },
            {
                name: 'pg_stat_user_indexes',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_user_indexes'],
                columns: [
                    { name: 'relid', dataType: 'INTEGER', notNull: true },
                    { name: 'indexrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'indexrelname', dataType: 'TEXT', notNull: true },
                    { name: 'idx_scan', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_tup_read', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_tup_fetch', dataType: 'BIGINT', notNull: true }
                ]
            },
            {
                name: 'pg_statio_user_indexes',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_statio_user_indexes'],
                columns: [
                    { name: 'relid', dataType: 'INTEGER', notNull: true },
                    { name: 'indexrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'indexrelname', dataType: 'TEXT', notNull: true },
                    { name: 'idx_blks_read', dataType: 'BIGINT', notNull: true },
                    { name: 'idx_blks_hit', dataType: 'BIGINT', notNull: true }
                ]
            },
            {
                name: 'pg_stat_activity',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_activity'],
                columns: [
                    { name: 'datid', dataType: 'INTEGER' },
                    { name: 'datname', dataType: 'TEXT' },
                    { name: 'pid', dataType: 'INTEGER', notNull: true },
                    { name: 'usesysid', dataType: 'INTEGER' },
                    { name: 'usename', dataType: 'TEXT' },
                    { name: 'application_name', dataType: 'TEXT' },
                    { name: 'client_addr', dataType: 'TEXT' },
                    { name: 'client_port', dataType: 'INTEGER' },
                    { name: 'backend_start', dataType: 'TIMESTAMPTZ' },
                    { name: 'xact_start', dataType: 'TIMESTAMPTZ' },
                    { name: 'query_start', dataType: 'TIMESTAMPTZ' },
                    { name: 'state_change', dataType: 'TIMESTAMPTZ' },
                    { name: 'wait_event_type', dataType: 'TEXT' },
                    { name: 'wait_event', dataType: 'TEXT' },
                    { name: 'state', dataType: 'TEXT' },
                    { name: 'query', dataType: 'TEXT' },
                    { name: 'backend_type', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_locks',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_locks'],
                columns: [
                    { name: 'locktype', dataType: 'TEXT', notNull: true },
                    { name: 'database', dataType: 'INTEGER' },
                    { name: 'relation', dataType: 'INTEGER' },
                    { name: 'page', dataType: 'INTEGER' },
                    { name: 'tuple', dataType: 'INTEGER' },
                    { name: 'virtualxid', dataType: 'TEXT' },
                    { name: 'transactionid', dataType: 'BIGINT' },
                    { name: 'classid', dataType: 'INTEGER' },
                    { name: 'objid', dataType: 'INTEGER' },
                    { name: 'objsubid', dataType: 'SMALLINT' },
                    { name: 'virtualtransaction', dataType: 'TEXT' },
                    { name: 'pid', dataType: 'INTEGER' },
                    { name: 'mode', dataType: 'TEXT', notNull: true },
                    { name: 'granted', dataType: 'BOOLEAN', notNull: true },
                    { name: 'fastpath', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_stat_replication',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_replication'],
                columns: [
                    { name: 'pid', dataType: 'INTEGER', notNull: true },
                    { name: 'usesysid', dataType: 'INTEGER' },
                    { name: 'usename', dataType: 'TEXT' },
                    { name: 'application_name', dataType: 'TEXT' },
                    { name: 'client_addr', dataType: 'TEXT' },
                    { name: 'client_hostname', dataType: 'TEXT' },
                    { name: 'client_port', dataType: 'INTEGER' },
                    { name: 'backend_start', dataType: 'TIMESTAMPTZ' },
                    { name: 'backend_xmin', dataType: 'TEXT' },
                    { name: 'state', dataType: 'TEXT' },
                    { name: 'sent_lsn', dataType: 'TEXT' },
                    { name: 'write_lsn', dataType: 'TEXT' },
                    { name: 'flush_lsn', dataType: 'TEXT' },
                    { name: 'replay_lsn', dataType: 'TEXT' },
                    { name: 'write_lag', dataType: 'TEXT' },
                    { name: 'flush_lag', dataType: 'TEXT' },
                    { name: 'replay_lag', dataType: 'TEXT' },
                    { name: 'sync_priority', dataType: 'INTEGER' },
                    { name: 'sync_state', dataType: 'TEXT' },
                    { name: 'reply_time', dataType: 'TIMESTAMPTZ' }
                ]
            },
            {
                name: 'pg_stat_wal_receiver',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stat_wal_receiver'],
                columns: [
                    { name: 'pid', dataType: 'INTEGER', notNull: true },
                    { name: 'status', dataType: 'TEXT', notNull: true },
                    { name: 'receive_start_lsn', dataType: 'TEXT' },
                    { name: 'receive_start_tli', dataType: 'INTEGER' },
                    { name: 'written_lsn', dataType: 'TEXT' },
                    { name: 'flushed_lsn', dataType: 'TEXT' },
                    { name: 'received_tli', dataType: 'INTEGER' },
                    { name: 'last_msg_send_time', dataType: 'TIMESTAMPTZ' },
                    { name: 'last_msg_receipt_time', dataType: 'TIMESTAMPTZ' },
                    { name: 'latest_end_lsn', dataType: 'TEXT' },
                    { name: 'latest_end_time', dataType: 'TIMESTAMPTZ' },
                    { name: 'slot_name', dataType: 'TEXT' },
                    { name: 'sender_host', dataType: 'TEXT' },
                    { name: 'sender_port', dataType: 'INTEGER' },
                    { name: 'conninfo', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_replication_slots',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_replication_slots'],
                columns: [
                    { name: 'slot_name', dataType: 'TEXT', notNull: true },
                    { name: 'plugin', dataType: 'TEXT' },
                    { name: 'slot_type', dataType: 'TEXT', notNull: true },
                    { name: 'datoid', dataType: 'INTEGER' },
                    { name: 'database', dataType: 'TEXT' },
                    { name: 'temporary', dataType: 'BOOLEAN', notNull: true },
                    { name: 'active', dataType: 'BOOLEAN', notNull: true },
                    { name: 'active_pid', dataType: 'INTEGER' },
                    { name: 'xmin', dataType: 'TEXT' },
                    { name: 'catalog_xmin', dataType: 'TEXT' },
                    { name: 'restart_lsn', dataType: 'TEXT' },
                    { name: 'confirmed_flush_lsn', dataType: 'TEXT' },
                    { name: 'wal_status', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_views',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_views'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'viewname', dataType: 'TEXT', notNull: true },
                    { name: 'viewowner', dataType: 'TEXT', notNull: true },
                    { name: 'definition', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_sequences',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_sequences'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'sequencename', dataType: 'TEXT', notNull: true },
                    { name: 'sequenceowner', dataType: 'TEXT', notNull: true },
                    { name: 'data_type', dataType: 'TEXT', notNull: true },
                    { name: 'start_value', dataType: 'BIGINT', notNull: true },
                    { name: 'min_value', dataType: 'BIGINT', notNull: true },
                    { name: 'max_value', dataType: 'BIGINT', notNull: true },
                    { name: 'increment_by', dataType: 'BIGINT', notNull: true },
                    { name: 'cycle', dataType: 'BOOLEAN', notNull: true },
                    { name: 'cache_size', dataType: 'BIGINT', notNull: true },
                    { name: 'last_value', dataType: 'BIGINT' }
                ]
            },
            {
                name: 'pg_enum',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_enum'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'enumtypid', dataType: 'INTEGER', notNull: true },
                    { name: 'enumsortorder', dataType: 'REAL', notNull: true },
                    { name: 'enumlabel', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_proc',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_proc'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'proname', dataType: 'TEXT', notNull: true },
                    { name: 'pronamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'proowner', dataType: 'INTEGER', notNull: true },
                    { name: 'prolang', dataType: 'INTEGER', notNull: true },
                    { name: 'prokind', dataType: 'TEXT', notNull: true },
                    { name: 'proretset', dataType: 'BOOLEAN', notNull: true },
                    { name: 'pronargs', dataType: 'SMALLINT', notNull: true },
                    { name: 'prorettype', dataType: 'INTEGER', notNull: true },
                    { name: 'proargtypes', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_depend',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_depend'],
                columns: [
                    { name: 'classid', dataType: 'INTEGER', notNull: true },
                    { name: 'objid', dataType: 'INTEGER', notNull: true },
                    { name: 'objsubid', dataType: 'INTEGER', notNull: true },
                    { name: 'refclassid', dataType: 'INTEGER', notNull: true },
                    { name: 'refobjid', dataType: 'INTEGER', notNull: true },
                    { name: 'refobjsubid', dataType: 'INTEGER', notNull: true },
                    { name: 'deptype', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_inherits',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_inherits'],
                columns: [
                    { name: 'inhrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'inhparent', dataType: 'INTEGER', notNull: true },
                    { name: 'inhseqno', dataType: 'INTEGER', notNull: true },
                    { name: 'inhdetachpending', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_extension',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_extension'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'extname', dataType: 'TEXT', notNull: true },
                    { name: 'extowner', dataType: 'INTEGER', notNull: true },
                    { name: 'extnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'extrelocatable', dataType: 'BOOLEAN', notNull: true },
                    { name: 'extversion', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_collation',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_collation'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'collname', dataType: 'TEXT', notNull: true },
                    { name: 'collnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'collowner', dataType: 'INTEGER', notNull: true },
                    { name: 'collprovider', dataType: 'TEXT', notNull: true },
                    { name: 'collisdeterministic', dataType: 'BOOLEAN', notNull: true },
                    { name: 'collencoding', dataType: 'INTEGER', notNull: true },
                    { name: 'collcollate', dataType: 'TEXT' },
                    { name: 'collctype', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_tablespace',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_tablespace'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'spcname', dataType: 'TEXT', notNull: true },
                    { name: 'spcowner', dataType: 'INTEGER', notNull: true },
                    { name: 'spcacl', dataType: 'TEXT[]' },
                    { name: 'spcoptions', dataType: 'TEXT[]' }
                ]
            },
            {
                name: 'pg_auth_members',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_auth_members'],
                columns: [
                    { name: 'roleid', dataType: 'INTEGER', notNull: true },
                    { name: 'member', dataType: 'INTEGER', notNull: true },
                    { name: 'grantor', dataType: 'INTEGER', notNull: true },
                    { name: 'admin_option', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_stats',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_stats'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'tablename', dataType: 'TEXT', notNull: true },
                    { name: 'attname', dataType: 'TEXT', notNull: true },
                    { name: 'inherited', dataType: 'BOOLEAN', notNull: true },
                    { name: 'null_frac', dataType: 'REAL', notNull: true },
                    { name: 'avg_width', dataType: 'INTEGER', notNull: true },
                    { name: 'n_distinct', dataType: 'REAL', notNull: true },
                    { name: 'most_common_vals', dataType: 'TEXT' },
                    { name: 'most_common_freqs', dataType: 'REAL[]' },
                    { name: 'histogram_bounds', dataType: 'TEXT' },
                    { name: 'correlation', dataType: 'REAL' }
                ]
            }
        ]
    },
    {
        name: 'information_schema',
        oid: INFORMATION_SCHEMA_OID,
        tables: [
            {
                name: 'schemata',
                oid: VIRTUAL_TABLE_OIDS['information_schema.schemata'],
                columns: [
                    { name: 'catalog_name', dataType: 'TEXT', notNull: true },
                    { name: 'schema_name', dataType: 'TEXT', notNull: true },
                    { name: 'schema_owner', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'tables',
                oid: VIRTUAL_TABLE_OIDS['information_schema.tables'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'table_type', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'columns',
                oid: VIRTUAL_TABLE_OIDS['information_schema.columns'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'column_name', dataType: 'TEXT', notNull: true },
                    { name: 'ordinal_position', dataType: 'INTEGER', notNull: true },
                    { name: 'column_default', dataType: 'TEXT' },
                    { name: 'is_nullable', dataType: 'TEXT', notNull: true },
                    { name: 'data_type', dataType: 'TEXT', notNull: true },
                    { name: 'character_maximum_length', dataType: 'INTEGER' },
                    { name: 'numeric_precision', dataType: 'INTEGER' },
                    { name: 'numeric_scale', dataType: 'INTEGER' },
                    { name: 'datetime_precision', dataType: 'INTEGER' },
                    { name: 'udt_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'udt_schema', dataType: 'TEXT', notNull: true },
                    { name: 'udt_name', dataType: 'TEXT', notNull: true },
                    { name: 'is_identity', dataType: 'TEXT', notNull: true },
                    { name: 'is_generated', dataType: 'TEXT', notNull: true },
                    { name: 'generation_expression', dataType: 'TEXT' },
                    { name: 'is_updatable', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'table_constraints',
                oid: VIRTUAL_TABLE_OIDS['information_schema.table_constraints'],
                columns: [
                    { name: 'constraint_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_schema', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_name', dataType: 'TEXT', notNull: true },
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_type', dataType: 'TEXT', notNull: true },
                    { name: 'is_deferrable', dataType: 'TEXT', notNull: true },
                    { name: 'initially_deferred', dataType: 'TEXT', notNull: true },
                    { name: 'enforced', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'key_column_usage',
                oid: VIRTUAL_TABLE_OIDS['information_schema.key_column_usage'],
                columns: [
                    { name: 'constraint_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_schema', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_name', dataType: 'TEXT', notNull: true },
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'column_name', dataType: 'TEXT', notNull: true },
                    { name: 'ordinal_position', dataType: 'INTEGER', notNull: true },
                    { name: 'position_in_unique_constraint', dataType: 'INTEGER' }
                ]
            },
            {
                name: 'referential_constraints',
                oid: VIRTUAL_TABLE_OIDS['information_schema.referential_constraints'],
                columns: [
                    { name: 'constraint_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_schema', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_name', dataType: 'TEXT', notNull: true },
                    { name: 'unique_constraint_catalog', dataType: 'TEXT' },
                    { name: 'unique_constraint_schema', dataType: 'TEXT' },
                    { name: 'unique_constraint_name', dataType: 'TEXT' },
                    { name: 'match_option', dataType: 'TEXT', notNull: true },
                    { name: 'update_rule', dataType: 'TEXT', notNull: true },
                    { name: 'delete_rule', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'constraint_column_usage',
                oid: VIRTUAL_TABLE_OIDS['information_schema.constraint_column_usage'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'column_name', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_schema', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_name', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'check_constraints',
                oid: VIRTUAL_TABLE_OIDS['information_schema.check_constraints'],
                columns: [
                    { name: 'constraint_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_schema', dataType: 'TEXT', notNull: true },
                    { name: 'constraint_name', dataType: 'TEXT', notNull: true },
                    { name: 'check_clause', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'views',
                oid: VIRTUAL_TABLE_OIDS['information_schema.views'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'view_definition', dataType: 'TEXT' },
                    { name: 'check_option', dataType: 'TEXT', notNull: true },
                    { name: 'is_updatable', dataType: 'TEXT', notNull: true },
                    { name: 'is_insertable_into', dataType: 'TEXT', notNull: true },
                    { name: 'is_trigger_updatable', dataType: 'TEXT', notNull: true },
                    { name: 'is_trigger_deletable', dataType: 'TEXT', notNull: true },
                    { name: 'is_trigger_insertable_into', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'sequences',
                oid: VIRTUAL_TABLE_OIDS['information_schema.sequences'],
                columns: [
                    { name: 'sequence_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'sequence_schema', dataType: 'TEXT', notNull: true },
                    { name: 'sequence_name', dataType: 'TEXT', notNull: true },
                    { name: 'data_type', dataType: 'TEXT', notNull: true },
                    { name: 'numeric_precision', dataType: 'INTEGER', notNull: true },
                    { name: 'numeric_precision_radix', dataType: 'INTEGER', notNull: true },
                    { name: 'numeric_scale', dataType: 'INTEGER', notNull: true },
                    { name: 'start_value', dataType: 'TEXT', notNull: true },
                    { name: 'minimum_value', dataType: 'TEXT', notNull: true },
                    { name: 'maximum_value', dataType: 'TEXT', notNull: true },
                    { name: 'increment', dataType: 'TEXT', notNull: true },
                    { name: 'cycle_option', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'table_privileges',
                oid: VIRTUAL_TABLE_OIDS['information_schema.table_privileges'],
                columns: [
                    { name: 'grantor', dataType: 'TEXT', notNull: true },
                    { name: 'grantee', dataType: 'TEXT', notNull: true },
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'privilege_type', dataType: 'TEXT', notNull: true },
                    { name: 'is_grantable', dataType: 'TEXT', notNull: true },
                    { name: 'with_hierarchy', dataType: 'TEXT', notNull: true }
                ]
            }
        ]
    }
];

/**
 * Formats a column's default expression for system catalog views and PgJDBC metadata.
 * Serial columns synthesize `nextval(...::regclass)` so clients detect auto-increment behavior.
 * @param {import('./ColumnDescriptor.js').ColumnDescriptor} col - Column descriptor
 * @param {string} schemaName - Owning schema name
 * @param {string} tableName - Owning table name
 * @returns {string|null} Default expression SQL string, or null if absent
 */
export function getColumnDefaultDisplay(col, schemaName, tableName) {
    if (col.isSerial) {
        const seqName = col.sequenceName || `${schemaName}.${tableName}_${col.name}_seq`;
        return `nextval('${seqName}'::regclass)`;
    }
    return col.hasDefault ? formatDefaultExpr(col.defaultExpr) : null;
}

/**
 * Return true if a schema name is a built-in virtual system schema.
 * @param {string} schemaName - Schema name to check
 * @returns {boolean}
 */
export function isVirtualSchemaName(schemaName) {
    return schemaName === 'pg_catalog' || schemaName === 'information_schema';
}

/**
 * Register built-in virtual system schemas (`pg_catalog`, `information_schema`)
 * and their `isVirtual: true` TableDescriptors into the Catalog without
 * advancing `nextOid` or persisting anything to `MANIFEST`.
 * @param {import('./Catalog.js').Catalog} catalog - Target catalog instance
 */
export function registerVirtualSystemTables(catalog) {
    for (const schemaDef of VIRTUAL_SCHEMA_DEFS) {
        const tablesMap = new Map();
        const schemaDesc = new SchemaDescriptor(schemaDef.name, tablesMap, schemaDef.oid, true);

        for (const tblDef of schemaDef.tables) {
            const cols = tblDef.columns.map(c => new ColumnDescriptor(c));
            const tableDesc = new TableDescriptor(tblDef.name, cols, null, schemaDef.name, tblDef.oid, true);
            tablesMap.set(tblDef.name, tableDesc);
            catalog.oidToObject.set(tblDef.oid, { type: 'table', descriptor: tableDesc });
        }

        catalog.schemas.set(schemaDef.name, schemaDesc);
        catalog.oidToObject.set(schemaDef.oid, { type: 'schema', descriptor: schemaDesc });
    }
}

/**
 * Lazily stream rows for a virtual system table from live Catalog state.
 * Supports equality predicate hints for O(1) schema/table/OID pruning so
 * large catalogs never materialize O(T * C) intermediate arrays.
 *
 * @param {import('./Catalog.js').Catalog} catalog - Live catalog instance
 * @param {string} schemaName - Virtual schema name (`pg_catalog` or `information_schema`)
 * @param {string} tableName - Virtual table name
 * @param {Object} [hints={}] - Pushed-down equality predicate hints (column -> value)
 * @param {Object|null} [session=null] - Active caller session for privilege-scoped views
 * @returns {AsyncGenerator<Array>} Stream of row value arrays
 */
export async function* streamVirtualTableRows(catalog, schemaName, tableName, hints = {}, session = null) {
    const key = `${schemaName}.${tableName}`;

    switch (key) {
        case 'pg_catalog.pg_namespace': {
            const resolveSchemaOwnerOid = (schema) => (
                (typeof catalog.getRole === 'function' ? catalog.getRole(schema.owner)?.oid : null) ?? POSTGRES_ROLE_OID
            );
            const formatNamespaceAcl = (schema) => {
                if (!schema.aclModified) {
                    return null;
                }
                const entries = [];
                for (const [grantee, privs] of (schema.acl || new Map()).entries()) {
                    if (privs.size > 0) {
                        const rolePart = grantee === 'PUBLIC' ? '' : grantee;
                        entries.push(`${rolePart}=${[...privs].sort().join(',')}/${schema.owner || 'postgres'}`);
                    }
                }
                return entries.length > 0 ? `{${entries.join(',')}}` : '{}';
            };
            if (hints.oid !== undefined) {
                const obj = catalog.getObjectByOid(hints.oid);
                if (obj && obj.type === 'schema') {
                    const s = obj.descriptor;
                    if (hints.nspname === undefined || s.name === hints.nspname) {
                        yield [s.oid, s.name, resolveSchemaOwnerOid(s), formatNamespaceAcl(s)];
                    }
                }
                return;
            }
            if (hints.nspname !== undefined) {
                const s = catalog.getSchema(hints.nspname);
                if (s) {
                    yield [s.oid, s.name, resolveSchemaOwnerOid(s), formatNamespaceAcl(s)];
                }
                return;
            }
            for (const s of catalog.schemas.values()) {
                yield [s.oid, s.name, resolveSchemaOwnerOid(s), formatNamespaceAcl(s)];
            }
            return;
        }

        case 'pg_catalog.pg_class': {
            if (hints.oid !== undefined) {
                const pkTableOid = getTableOidFromSyntheticPkIndexOid(hints.oid);
                if (pkTableOid !== null) {
                    const obj = catalog.getObjectByOid(pkTableOid);
                    if (obj && obj.type === 'table' && !obj.descriptor.isVirtual) {
                        const t = obj.descriptor;
                        const pkCols = _getTablePkColumns(t);
                        if (pkCols.length > 0) {
                            const s = catalog.getSchema(t.schema ?? 'public');
                            const pkName = _getPkIndexName(t);
                            if (s && !t.indexes.has(pkName) && _matchesClassHints(pkName, s.oid, 'i', hints)) {
                                yield _buildClassPkIndexRow(catalog, s, t, pkName, pkCols.length);
                            }
                        }
                    }
                    return;
                }
                const obj = catalog.getObjectByOid(hints.oid);
                if (obj && obj.type === 'table') {
                    const t = obj.descriptor;
                    const s = catalog.getSchema(t.schema ?? 'public');
                    if (s && _matchesClassHints(t.name, s.oid, 'r', hints)) {
                        yield _buildClassTableRow(catalog, s, t);
                    }
                } else if (obj && obj.type === 'view') {
                    const v = obj.descriptor;
                    const s = catalog.getSchema(v.schema ?? 'public');
                    if (s && _matchesClassHints(v.name, s.oid, 'v', hints)) {
                        yield _buildClassViewRow(catalog, s, v);
                    }
                } else if (obj && obj.type === 'index') {
                    const idx = obj.descriptor;
                    const s = catalog.getSchema(idx.schema ?? 'public');
                    if (s && _matchesClassHints(idx.name, s.oid, 'i', hints)) {
                        yield _buildClassIndexRow(catalog, s, idx);
                    }
                } else if (catalog.sequences instanceof Map) {
                    for (const [seqKey, seqState] of catalog.sequences.entries()) {
                        if ((seqState?.oid ?? getSequenceOid(seqKey)) === hints.oid) {
                            const { schemaName: seqSchema, seqName } = _splitSequenceKey(seqKey);
                            const s = catalog.getSchema(seqSchema);
                            if (s && _matchesClassHints(seqName, s.oid, 'S', hints)) {
                                yield _buildClassSequenceRow(catalog, s, seqKey, seqName);
                            }
                            break;
                        }
                    }
                }
                return;
            }

            let schemasIter = catalog.schemas.values();
            if (hints.relnamespace !== undefined) {
                const nsObj = catalog.getObjectByOid(hints.relnamespace);
                schemasIter = (nsObj && nsObj.type === 'schema') ? [nsObj.descriptor] : [];
            }

            for (const s of schemasIter) {
                if (hints.relkind === undefined || hints.relkind === 'r') {
                    if (hints.relname !== undefined) {
                        const t = s.tables.get(hints.relname);
                        if (t) yield _buildClassTableRow(catalog, s, t);
                    } else {
                        for (const t of s.tables.values()) {
                            yield _buildClassTableRow(catalog, s, t);
                        }
                    }
                }
                if (hints.relkind === undefined || hints.relkind === 'v') {
                    if (hints.relname !== undefined) {
                        const v = s.views?.get(hints.relname);
                        if (v) yield _buildClassViewRow(catalog, s, v);
                    } else if (s.views) {
                        for (const v of s.views.values()) {
                            yield _buildClassViewRow(catalog, s, v);
                        }
                    }
                }
                if (hints.relkind === undefined || hints.relkind === 'i') {
                    for (const t of s.tables.values()) {
                        for (const idx of t.indexes.values()) {
                            if (hints.relname === undefined || idx.name === hints.relname) {
                                yield _buildClassIndexRow(catalog, s, idx, t);
                            }
                        }
                        if (!t.isVirtual) {
                            const pkCols = _getTablePkColumns(t);
                            if (pkCols.length > 0) {
                                const pkName = _getPkIndexName(t);
                                if (!t.indexes.has(pkName) && (hints.relname === undefined || pkName === hints.relname)) {
                                    yield _buildClassPkIndexRow(catalog, s, t, pkName, pkCols.length);
                                }
                            }
                        }
                    }
                }
                if ((hints.relkind === undefined || hints.relkind === 'S') && catalog.sequences instanceof Map) {
                    const prefix = `${s.name}.`;
                    for (const seqKey of catalog.sequences.keys()) {
                        if (!seqKey.startsWith(prefix)) continue;
                        const seqName = seqKey.slice(prefix.length);
                        if (hints.relname !== undefined && seqName !== hints.relname) continue;
                        yield _buildClassSequenceRow(catalog, s, seqKey, seqName);
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_attribute': {
            let tablesIter;
            if (hints.attrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.attrelid);
                tablesIter = (obj && (obj.type === 'table' || obj.type === 'view')) ? [obj.descriptor] : [];
            } else {
                tablesIter = _iterateAllTablesAndViews(catalog);
            }

            for (const table of tablesIter) {
                for (let i = 0; i < table.columns.length; i++) {
                    const col = table.columns[i];
                    if (hints.attname !== undefined && col.name !== hints.attname) continue;
                    const enumRec = !SQL_TYPE_TO_PG_META.has(col.dataType?.toUpperCase())
                        ? catalog.resolveEnumType?.(col.dataType)
                        : null;
                    const meta = enumRec
                        ? { oid: enumRec.oid ?? BUILTIN_TYPE_OIDS.TEXT, typlen: 4, typcategory: 'E', typelem: 0 }
                        : (SQL_TYPE_TO_PG_META.get(col.dataType?.toUpperCase()) ?? DEFAULT_PG_TYPE_META);
                    const typmod = computeAttTypmod(col);
                    const isStringCol = meta.typcategory === 'S' || (
                        meta.typcategory === 'A' &&
                        [BUILTIN_TYPE_OIDS.TEXT, BUILTIN_TYPE_OIDS.VARCHAR, BUILTIN_TYPE_OIDS.CHAR].includes(meta.typelem)
                    );
                    const attndims = String(col.dataType || '').trim().endsWith('[]') ? 1 : 0;
                    yield [
                        table.oid,
                        col.name,
                        meta.oid,
                        meta.typlen,
                        i + 1,
                        typmod,
                        Boolean(col.notNull || col.primaryKey),
                        Boolean(col.hasDefault || col.isSerial),
                        false,
                        '',
                        '',
                        isStringCol ? DEFAULT_COLLATION_OID : 0,
                        attndims
                    ];
                }
            }
            return;
        }

        case 'pg_catalog.pg_tables': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }

            for (const s of schemasIter) {
                if (hints.tablename !== undefined) {
                    const t = s.tables.get(hints.tablename);
                    if (t) {
                        yield [s.name, t.name, 'postgres', null, t.indexes.size > 0, false, false, false];
                    }
                } else {
                    for (const t of s.tables.values()) {
                        yield [s.name, t.name, 'postgres', null, t.indexes.size > 0, false, false, false];
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_indexes': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }

            for (const s of schemasIter) {
                if (s.isVirtual) continue;
                const tablesIter = hints.tablename !== undefined
                    ? (s.tables.has(hints.tablename) ? [s.tables.get(hints.tablename)] : [])
                    : s.tables.values();

                for (const t of tablesIter) {
                    if (t.isVirtual) continue;
                    const pkCols = _getTablePkColumns(t);
                    const pkName = _getPkIndexName(t);
                    if (pkCols.length > 0 && !t.indexes.has(pkName)) {
                        if (hints.indexname === undefined || pkName === hints.indexname) {
                            yield [
                                s.name,
                                t.name,
                                pkName,
                                null,
                                `CREATE UNIQUE INDEX ${pkName} ON ${s.name}.${t.name} USING btree (${pkCols.join(', ')})`
                            ];
                        }
                    }
                    for (const idx of t.indexes.values()) {
                        if (hints.indexname !== undefined && idx.name !== hints.indexname) continue;
                        yield [
                            s.name,
                            t.name,
                            idx.name,
                            null,
                            formatCreateIndexDefSql(idx, s.name)
                        ];
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_index': {
            if (hints.indexrelid !== undefined) {
                const pkTableOid = getTableOidFromSyntheticPkIndexOid(hints.indexrelid);
                if (pkTableOid !== null) {
                    const obj = catalog.getObjectByOid(pkTableOid);
                    if (obj && obj.type === 'table' && !obj.descriptor.isVirtual) {
                        const table = obj.descriptor;
                        const pkCols = _getTablePkColumns(table);
                        const pkName = _getPkIndexName(table);
                        if (pkCols.length > 0 && !table.indexes.has(pkName) && (hints.indrelid === undefined || table.oid === hints.indrelid)) {
                            yield _buildPgPkIndexRow(table, pkCols);
                        }
                    }
                    return;
                }
                const obj = catalog.getObjectByOid(hints.indexrelid);
                if (obj && obj.type === 'index') {
                    const idx = obj.descriptor;
                    const table = catalog.resolveTable(idx.schema ?? 'public', idx.tableName);
                    if (hints.indrelid === undefined || table?.oid === hints.indrelid) {
                        yield _buildPgIndexRow(idx, table);
                    }
                }
                return;
            }
            if (hints.indrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.indrelid);
                if (obj && obj.type === 'table') {
                    const table = obj.descriptor;
                    for (const idx of table.indexes.values()) {
                        yield _buildPgIndexRow(idx, table);
                    }
                    if (!table.isVirtual) {
                        const pkCols = _getTablePkColumns(table);
                        const pkName = _getPkIndexName(table);
                        if (pkCols.length > 0 && !table.indexes.has(pkName)) {
                            yield _buildPgPkIndexRow(table, pkCols);
                        }
                    }
                }
                return;
            }
            for (const idx of catalog.indexes.values()) {
                const table = catalog.resolveTable(idx.schema ?? 'public', idx.tableName);
                yield _buildPgIndexRow(idx, table);
            }
            for (const table of _iterateAllTables(catalog)) {
                if (table.isVirtual) continue;
                const pkCols = _getTablePkColumns(table);
                const pkName = _getPkIndexName(table);
                if (pkCols.length > 0 && !table.indexes.has(pkName)) {
                    yield _buildPgPkIndexRow(table, pkCols);
                }
            }
            return;
        }

        case 'pg_catalog.pg_type': {
            for (const t of BUILTIN_TYPE_METADATA) {
                if (hints.oid !== undefined && t.oid !== hints.oid) continue;
                if (hints.typname !== undefined && t.typname !== hints.typname) continue;
                if (hints.typnamespace !== undefined && PG_CATALOG_OID !== hints.typnamespace) continue;
                yield [
                    t.oid,
                    t.typname,
                    PG_CATALOG_OID,
                    t.typlen,
                    'b',
                    t.typcategory,
                    true,
                    ',',
                    0,
                    0,
                    t.typelem,
                    t.typarray,
                    -1,
                    false,
                    null
                ];
            }
            if (catalog.types instanceof Map) {
                for (const enumRec of catalog.types.values()) {
                    const s = catalog.getSchema(enumRec.schema);
                    const nsOid = s?.oid ?? 0;
                    const typeOid = enumRec.oid ?? 0;
                    if (hints.oid !== undefined && typeOid !== hints.oid) continue;
                    if (hints.typname !== undefined && enumRec.name !== hints.typname) continue;
                    if (hints.typnamespace !== undefined && nsOid !== hints.typnamespace) continue;
                    yield [
                        typeOid,
                        enumRec.name,
                        nsOid,
                        4,
                        'e',
                        'E',
                        true,
                        ',',
                        0,
                        0,
                        0,
                        0,
                        -1,
                        false,
                        null
                    ];
                }
            }
            return;
        }

        case 'pg_catalog.pg_settings': {
            for (const row of _iteratePgSettingsRows()) {
                if (hints.name !== undefined && row[0] !== hints.name) continue;
                yield row;
            }
            return;
        }

        case 'pg_catalog.pg_constraint': {
            let tablesIter;
            if (hints.conrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.conrelid);
                tablesIter = (obj && obj.type === 'table') ? [obj.descriptor] : [];
            } else {
                tablesIter = _iterateAllTables(catalog);
            }

            for (const table of tablesIter) {
                if (table.isVirtual) continue;
                const schema = catalog.getSchema(table.schema ?? 'public');
                if (!schema) continue;
                if (hints.connamespace !== undefined && schema.oid !== hints.connamespace) continue;

                for (const row of _buildTableConstraintRows(catalog, schema, table)) {
                    if (hints.oid !== undefined && row[0] !== hints.oid) continue;
                    if (hints.conname !== undefined && row[1] !== hints.conname) continue;
                    if (hints.contype !== undefined && row[3] !== hints.contype) continue;
                    if (hints.confrelid !== undefined && row[9] !== hints.confrelid) continue;
                    yield row;
                }
            }
            return;
        }

        case 'pg_catalog.pg_attrdef': {
            let tablesIter;
            if (hints.adrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.adrelid);
                tablesIter = (obj && obj.type === 'table') ? [obj.descriptor] : [];
            } else {
                tablesIter = _iterateAllTables(catalog);
            }

            for (const table of tablesIter) {
                if (table.isVirtual) continue;
                const tableSchema = table.schema ?? 'public';
                for (let i = 0; i < table.columns.length; i++) {
                    const col = table.columns[i];
                    if (!col.hasDefault && !col.isSerial) continue;
                    const attnum = i + 1;
                    if (hints.adnum !== undefined && attnum !== hints.adnum) continue;
                    const oid = getAttrdefOid(table.oid, attnum);
                    if (hints.oid !== undefined && oid !== hints.oid) continue;
                    yield [oid, table.oid, attnum, getColumnDefaultDisplay(col, tableSchema, table.name) ?? ''];
                }
            }
            return;
        }

        case 'pg_catalog.pg_description': {
            return;
        }

        case 'pg_catalog.pg_am': {
            if (hints.oid !== undefined && hints.oid !== BTREE_AM_OID) return;
            if (hints.amname !== undefined && hints.amname !== 'btree') return;
            yield [BTREE_AM_OID, 'btree', 'i', true];
            return;
        }

        case 'pg_catalog.pg_database': {
            const dbNames = typeof catalog.listDatabases === 'function'
                ? catalog.listDatabases()
                : ['relational'];
            for (let i = 0; i < dbNames.length; i++) {
                const datname = dbNames[i];
                const oid = DATABASE_OID_BASE + i;
                if (hints.oid !== undefined && oid !== hints.oid) continue;
                if (hints.datname !== undefined && datname !== hints.datname) continue;
                const dbMeta = typeof catalog.getDatabaseMeta === 'function'
                    ? catalog.getDatabaseMeta(datname)
                    : { owner: 'postgres', tablespace: 'pg_default' };
                const ownerRole = typeof catalog.getRole === 'function'
                    ? catalog.getRole(dbMeta.owner)
                    : null;
                const datdba = ownerRole?.oid ?? POSTGRES_ROLE_OID;
                yield [oid, datname, datdba, 6, 'C', 'C', false, true, -1];
            }
            return;
        }

        case 'pg_catalog.pg_roles': {
            const rolesList = typeof catalog.listRoles === 'function'
                ? catalog.listRoles()
                : [{
                    oid: POSTGRES_ROLE_OID,
                    name: 'postgres',
                    isSuperuser: true,
                    canInherit: true,
                    canCreateRole: true,
                    canCreateDb: true,
                    canLogin: true,
                    canReplication: true,
                    connLimit: -1,
                    bypassRls: true
                }];
            for (const r of rolesList) {
                if (hints.oid !== undefined && r.oid !== hints.oid) continue;
                if (hints.rolname !== undefined && r.name !== hints.rolname) continue;
                yield [
                    r.oid,
                    r.name,
                    Boolean(r.isSuperuser),
                    r.canInherit !== undefined ? Boolean(r.canInherit) : true,
                    Boolean(r.canCreateRole),
                    Boolean(r.canCreateDb),
                    r.canLogin !== undefined ? Boolean(r.canLogin) : true,
                    Boolean(r.canReplication),
                    r.connLimit ?? -1,
                    Boolean(r.bypassRls)
                ];
            }
            return;
        }

        case 'pg_catalog.pg_user': {
            const rolesList = typeof catalog.listRoles === 'function'
                ? catalog.listRoles()
                : [{
                    oid: POSTGRES_ROLE_OID,
                    name: 'postgres',
                    isSuperuser: true,
                    canCreateDb: true,
                    canLogin: true,
                    canReplication: true,
                    bypassRls: true
                }];
            for (const r of rolesList) {
                if (r.canLogin === false) continue;
                if (hints.usename !== undefined && r.name !== hints.usename) continue;
                if (hints.usesysid !== undefined && r.oid !== hints.usesysid) continue;
                yield [
                    r.name,
                    r.oid,
                    Boolean(r.canCreateDb),
                    Boolean(r.isSuperuser),
                    Boolean(r.canReplication),
                    Boolean(r.bypassRls),
                    '********',
                    null
                ];
            }
            return;
        }

        case 'pg_catalog.pg_stat_archiver': {
            yield [0n, null, null, 0n, null, null, null];
            return;
        }

        case 'pg_catalog.pg_stat_bgwriter': {
            yield [0n, 0n, 0, 0, 0n, 0n, 0n, 0n, 0n, 0n, null];
            return;
        }

        case 'pg_catalog.pg_stat_database':
        case 'pg_catalog.pg_stat_database_conflicts': {
            const dbNames = typeof catalog.listDatabases === 'function'
                ? catalog.listDatabases()
                : ['relational'];
            for (let i = 0; i < dbNames.length; i++) {
                const datname = dbNames[i];
                const datid = DATABASE_OID_BASE + i;
                if (hints.datid !== undefined && datid !== hints.datid) continue;
                if (hints.datname !== undefined && datname !== hints.datname) continue;
                if (key === 'pg_catalog.pg_stat_database') {
                    yield [datid, datname, 1, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0, 0, null];
                } else {
                    yield [datid, datname, 0n, 0n, 0n, 0n, 0n];
                }
            }
            return;
        }

        case 'pg_catalog.pg_stat_user_tables':
        case 'pg_catalog.pg_statio_user_tables': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (s.isVirtual) continue;
                const tablesIter = hints.relname !== undefined
                    ? (s.tables.has(hints.relname) ? [s.tables.get(hints.relname)] : [])
                    : s.tables.values();
                for (const t of tablesIter) {
                    if (t.isVirtual) continue;
                    if (hints.relid !== undefined && t.oid !== hints.relid) continue;
                    if (key === 'pg_catalog.pg_stat_user_tables') {
                        const liveTup = BigInt(catalog.getRowCount(`${s.name}.${t.name}`) || 0);
                        yield [
                            t.oid, s.name, t.name,
                            0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n,
                            liveTup, 0n, 0n,
                            null, null, null, null,
                            0n, 0n, 0n, 0n
                        ];
                    } else {
                        yield [t.oid, s.name, t.name, 0n, 0n, 0n, 0n, 0n, 0n, 0n, 0n];
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_stat_user_indexes':
        case 'pg_catalog.pg_statio_user_indexes': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (s.isVirtual) continue;
                const tablesIter = hints.relname !== undefined
                    ? (s.tables.has(hints.relname) ? [s.tables.get(hints.relname)] : [])
                    : s.tables.values();
                for (const t of tablesIter) {
                    if (t.isVirtual) continue;
                    if (hints.relid !== undefined && t.oid !== hints.relid) continue;

                    const emitIndexRow = (indexrelid, indexrelname) => {
                        if (hints.indexrelid !== undefined && indexrelid !== hints.indexrelid) return null;
                        if (hints.indexrelname !== undefined && indexrelname !== hints.indexrelname) return null;
                        return key === 'pg_catalog.pg_stat_user_indexes'
                            ? [t.oid, indexrelid, s.name, t.name, indexrelname, 0n, 0n, 0n]
                            : [t.oid, indexrelid, s.name, t.name, indexrelname, 0n, 0n];
                    };

                    const pkCols = _getTablePkColumns(t);
                    const pkName = _getPkIndexName(t);
                    if (pkCols.length > 0 && !t.indexes.has(pkName)) {
                        const row = emitIndexRow(getSyntheticPkIndexOid(t.oid), pkName);
                        if (row) yield row;
                    }
                    for (const idx of t.indexes.values()) {
                        const row = emitIndexRow(idx.oid, idx.name);
                        if (row) yield row;
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_stat_activity': {
            const dbNames = typeof catalog.listDatabases === 'function'
                ? catalog.listDatabases()
                : ['relational'];
            const sessions = typeof catalog.listActiveSessions === 'function'
                ? catalog.listActiveSessions()
                : [];
            const activeRole = getCurrentUser(session);
            const hasRoleLookup = typeof catalog.getRole === 'function';
            const viewerIsSuperuser = hasRoleLookup
                ? isSuperuser(catalog, activeRole)
                : activeRole === 'postgres';
            const effectiveRoles = hasRoleLookup
                ? getEffectiveRoles(catalog, activeRole)
                : new Set([activeRole]);
            const toTs = (d) => (d instanceof Date ? new TimestampTZValue(d.toISOString()) : null);
            for (const s of sessions) {
                if (hints.pid !== undefined && s.pid !== hints.pid) continue;
                if (hints.datname !== undefined && s.datname !== hints.datname) continue;
                if (hints.usename !== undefined && s.usename !== hints.usename) continue;
                if (hints.state !== undefined && s.state !== hints.state) continue;

                const dbIdx = dbNames.indexOf(s.datname);
                const datid = dbIdx >= 0 ? DATABASE_OID_BASE + dbIdx : DATABASE_OID_BASE;
                const role = hasRoleLookup ? catalog.getRole(s.usename) : null;
                const usesysid = role?.oid ?? POSTGRES_ROLE_OID;
                const txWaiting = s.txId !== null && typeof catalog.isTxWaitingOnLock === 'function'
                    ? catalog.isTxWaitingOnLock(s.txId)
                    : false;
                const advWaiting = !txWaiting && s.advisorySessionId && typeof catalog.isSessionWaitingOnAdvisory === 'function'
                    ? catalog.isSessionWaitingOnAdvisory(s.advisorySessionId)
                    : false;
                const waiting = txWaiting || advWaiting;
                const waitEventType = waiting ? 'Lock' : s.waitEventType;
                const waitEvent = txWaiting
                    ? (typeof catalog.getWaitLockType === 'function' ? (catalog.getWaitLockType(s.txId) || 'tuple') : 'tuple')
                    : (advWaiting ? 'advisory' : s.waitEvent);
                const canInspectSession = viewerIsSuperuser || Boolean(s.usename && effectiveRoles.has(s.usename));

                yield [
                    datid,
                    s.datname,
                    s.pid,
                    usesysid,
                    s.usename,
                    s.applicationName || '',
                    canInspectSession ? s.clientAddr : null,
                    canInspectSession ? s.clientPort : null,
                    toTs(s.backendStart),
                    toTs(s.xactStart),
                    toTs(s.queryStart),
                    toTs(s.stateChange),
                    waitEventType,
                    waitEvent,
                    s.state,
                    canInspectSession ? s.query : '<insufficient privilege>',
                    s.backendType
                ];
            }
            return;
        }

        case 'pg_catalog.pg_stat_replication': {
            const standbys = typeof catalog.getReplicationStandbys === 'function'
                ? catalog.getReplicationStandbys()
                : [];
            const toTs = (iso) => (iso ? new TimestampTZValue(iso) : null);
            for (const sb of standbys) {
                if (hints.application_name !== undefined && sb.application_name !== hints.application_name) continue;
                if (hints.state !== undefined && sb.state !== hints.state) continue;
                yield [
                    sb.pid,
                    sb.usesysid,
                    sb.usename,
                    sb.application_name,
                    sb.client_addr,
                    sb.client_hostname,
                    sb.client_port,
                    toTs(sb.backend_start),
                    sb.backend_xmin,
                    sb.state,
                    sb.sent_lsn,
                    sb.write_lsn,
                    sb.flush_lsn,
                    sb.replay_lsn,
                    sb.write_lag,
                    sb.flush_lag,
                    sb.replay_lag,
                    sb.sync_priority,
                    sb.sync_state,
                    toTs(sb.reply_time)
                ];
            }
            return;
        }

        case 'pg_catalog.pg_stat_wal_receiver': {
            const rows = typeof catalog.getWalReceiverStats === 'function'
                ? catalog.getWalReceiverStats()
                : [];
            const toTs = (iso) => (iso ? new TimestampTZValue(iso) : null);
            for (const wr of rows) {
                yield [
                    wr.pid,
                    wr.status,
                    wr.receive_start_lsn,
                    wr.receive_start_tli,
                    wr.written_lsn,
                    wr.flushed_lsn,
                    wr.received_tli,
                    toTs(wr.last_msg_send_time),
                    toTs(wr.last_msg_receipt_time),
                    wr.latest_end_lsn,
                    toTs(wr.latest_end_time),
                    wr.slot_name,
                    wr.sender_host,
                    wr.sender_port,
                    wr.conninfo
                ];
            }
            return;
        }

        case 'pg_catalog.pg_replication_slots': {
            const slots = typeof catalog.getReplicationSlots === 'function'
                ? catalog.getReplicationSlots()
                : [];
            for (const slot of slots) {
                if (hints.slot_name !== undefined && slot.slot_name !== hints.slot_name) continue;
                if (hints.slot_type !== undefined && slot.slot_type !== hints.slot_type) continue;
                yield [
                    slot.slot_name,
                    slot.plugin,
                    slot.slot_type,
                    slot.datoid,
                    slot.database,
                    slot.temporary,
                    slot.active,
                    slot.active_pid,
                    slot.xmin,
                    slot.catalog_xmin,
                    slot.restart_lsn,
                    slot.confirmed_flush_lsn,
                    slot.wal_status
                ];
            }
            return;
        }

        case 'pg_catalog.pg_locks': {
            const dbNames = typeof catalog.listDatabases === 'function'
                ? catalog.listDatabases()
                : ['relational'];
            const currentDb = typeof catalog.getDatabaseName === 'function'
                ? catalog.getDatabaseName()
                : 'relational';
            const dbIdx = dbNames.indexOf(currentDb);
            const databaseOid = dbIdx >= 0 ? DATABASE_OID_BASE + dbIdx : DATABASE_OID_BASE;
            const locks = typeof catalog.getLockSnapshot === 'function'
                ? catalog.getLockSnapshot()
                : [];

            for (const lock of locks) {
                const table = (lock.schemaName && lock.tableName)
                    ? catalog.resolveTable(lock.schemaName, lock.tableName)
                    : null;
                const relationOid = table?.oid ?? null;
                const pid = lock.pid !== undefined && lock.pid !== null
                    ? lock.pid
                    : (typeof catalog.findPidByTxId === 'function'
                        ? catalog.findPidByTxId(lock.transactionid)
                        : null);

                if (hints.locktype !== undefined && lock.locktype !== hints.locktype) continue;
                if (hints.pid !== undefined && pid !== hints.pid) continue;
                if (hints.granted !== undefined && lock.granted !== hints.granted) continue;
                if (hints.mode !== undefined && lock.mode !== hints.mode) continue;
                if (hints.relation !== undefined && relationOid !== hints.relation) continue;

                yield [
                    lock.locktype,
                    databaseOid,
                    relationOid,
                    null,
                    null,
                    null,
                    lock.locktype === 'tuple' && lock.transactionid !== null ? BigInt(lock.transactionid) : null,
                    lock.classid ?? null,
                    lock.objid ?? null,
                    lock.objsubid ?? null,
                    lock.transactionid !== null ? String(lock.transactionid) : null,
                    pid,
                    lock.mode,
                    lock.granted,
                    false
                ];
            }
            return;
        }

        case 'pg_catalog.pg_views': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (!s.views) continue;
                if (hints.viewname !== undefined) {
                    const v = s.views.get(hints.viewname);
                    if (v) {
                        yield [s.name, v.name, v.owner || 'postgres', v.querySql ?? null];
                    }
                } else {
                    for (const v of s.views.values()) {
                        yield [s.name, v.name, v.owner || 'postgres', v.querySql ?? null];
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_sequences': {
            if (!(catalog.sequences instanceof Map)) return;
            for (const [seqKey, seqState] of catalog.sequences.entries()) {
                const { schemaName: sName, seqName } = _splitSequenceKey(seqKey);
                if (hints.schemaname !== undefined && sName !== hints.schemaname) continue;
                if (hints.sequencename !== undefined && seqName !== hints.sequencename) continue;
                const owner = _resolveSequenceOwnerName(catalog, seqKey);
                const inc = seqState?.increment ?? 1n;
                yield [
                    sName,
                    seqName,
                    owner,
                    'bigint',
                    seqState?.startValue ?? 1n,
                    seqState?.minValue ?? (inc > 0n ? 1n : -9223372036854775808n),
                    seqState?.maxValue ?? (inc > 0n ? 9223372036854775807n : -1n),
                    inc,
                    Boolean(seqState?.cycle),
                    seqState?.cache ?? 1n,
                    seqState?.isCalled ? BigInt(seqState.value) : null
                ];
            }
            return;
        }

        case 'pg_catalog.pg_enum': {
            if (!(catalog.types instanceof Map)) return;
            for (const enumRec of catalog.types.values()) {
                if (enumRec.kind !== 'enum') continue;
                const enumTypId = enumRec.oid ?? 0;
                if (hints.enumtypid !== undefined && enumTypId !== hints.enumtypid) continue;
                const labels = enumRec.labels || [];
                for (let i = 0; i < labels.length; i++) {
                    const label = labels[i];
                    if (hints.enumlabel !== undefined && label !== hints.enumlabel) continue;
                    const enumOid = (1 << 29) + (((enumTypId * 131) + i + 1) & 0x0fffffff);
                    if (hints.oid !== undefined && enumOid !== hints.oid) continue;
                    yield [enumOid, enumTypId, i + 1, label];
                }
            }
            return;
        }

        case 'pg_catalog.pg_proc': {
            for (const p of STATIC_PG_PROCS) {
                if (hints.oid !== undefined && p.oid !== hints.oid) continue;
                if (hints.proname !== undefined && p.proname !== hints.proname) continue;
                if (hints.pronamespace !== undefined && PG_CATALOG_OID !== hints.pronamespace) continue;
                yield [
                    p.oid,
                    p.proname,
                    PG_CATALOG_OID,
                    POSTGRES_ROLE_OID,
                    12,
                    p.prokind,
                    p.proretset,
                    p.pronargs,
                    p.prorettype,
                    p.proargtypes
                ];
            }
            return;
        }

        case 'pg_catalog.pg_depend': {
            const pgClassOid = VIRTUAL_TABLE_OIDS['pg_catalog.pg_class'];
            const pgConstraintOid = VIRTUAL_TABLE_OIDS['pg_catalog.pg_constraint'];
            for (const s of catalog.schemas.values()) {
                if (s.isVirtual) continue;
                for (const t of s.tables.values()) {
                    if (t.isVirtual) continue;
                    // Serial sequence -> owning table column auto-dependencies
                    for (let i = 0; i < t.columns.length; i++) {
                        const col = t.columns[i];
                        if (!col.isSerial) continue;
                        const seqKey = col.sequenceName || `${s.name}.${t.name}_${col.name}_seq`;
                        const seqOid = getSequenceOid(seqKey);
                        const row = [pgClassOid, seqOid, 0, pgClassOid, t.oid, i + 1, 'a'];
                        if (hints.objid !== undefined && row[1] !== hints.objid) continue;
                        if (hints.refobjid !== undefined && row[4] !== hints.refobjid) continue;
                        yield row;
                    }
                    // Table constraint -> owning table dependencies
                    for (const cRow of _buildTableConstraintRows(catalog, s, t)) {
                        const row = [pgConstraintOid, cRow[0], 0, pgClassOid, t.oid, 0, 'a'];
                        if (hints.objid !== undefined && row[1] !== hints.objid) continue;
                        if (hints.refobjid !== undefined && row[4] !== hints.refobjid) continue;
                        yield row;
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_inherits': {
            return;
        }

        case 'pg_catalog.pg_extension': {
            return;
        }

        case 'pg_catalog.pg_collation': {
            for (const row of STATIC_PG_COLLATIONS) {
                if (hints.oid !== undefined && row[0] !== hints.oid) continue;
                if (hints.collname !== undefined && row[1] !== hints.collname) continue;
                yield [...row];
            }
            return;
        }

        case 'pg_catalog.pg_tablespace': {
            for (const row of STATIC_PG_TABLESPACES) {
                if (hints.oid !== undefined && row[0] !== hints.oid) continue;
                if (hints.spcname !== undefined && row[1] !== hints.spcname) continue;
                yield [...row];
            }
            return;
        }

        case 'pg_catalog.pg_auth_members': {
            const rolesList = typeof catalog.listRoles === 'function' ? catalog.listRoles() : [];
            const roleByName = new Map(rolesList.map(r => [r.name, r]));
            for (const memberRole of rolesList) {
                if (!memberRole.memberOf) continue;
                for (const parentName of memberRole.memberOf) {
                    const parentRole = roleByName.get(parentName);
                    if (!parentRole) continue;
                    if (hints.roleid !== undefined && parentRole.oid !== hints.roleid) continue;
                    if (hints.member !== undefined && memberRole.oid !== hints.member) continue;
                    yield [parentRole.oid, memberRole.oid, POSTGRES_ROLE_OID, false];
                }
            }
            return;
        }

        case 'pg_catalog.pg_stats': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (s.isVirtual) continue;
                const tablesIter = hints.tablename !== undefined
                    ? (s.tables.has(hints.tablename) ? [s.tables.get(hints.tablename)] : [])
                    : s.tables.values();
                for (const t of tablesIter) {
                    if (t.isVirtual) continue;
                    const colStats = typeof catalog.getColumnStats === 'function'
                        ? catalog.getColumnStats(`${s.name}.${t.name}`)
                        : null;
                    if (!colStats || colStats.size === 0) continue;
                    for (const [attname, st] of colStats.entries()) {
                        if (hints.attname !== undefined && attname !== hints.attname) continue;
                        const col = t.columns.find(c => c.name === attname);
                        const meta = col ? getPgTypeMeta(col.dataType) : DEFAULT_PG_TYPE_META;
                        const avgWidth = meta.typlen > 0 ? meta.typlen : 32;
                        const histText = Array.isArray(st.histogram) && st.histogram.length > 0
                            ? `{${st.histogram.map(v => String(v)).join(',')}}`
                            : null;
                        yield [
                            s.name,
                            t.name,
                            attname,
                            false,
                            Number(st.nullFrac ?? 0),
                            avgWidth,
                            Number(st.nDistinct ?? 0),
                            null,
                            null,
                            histText,
                            null
                        ];
                    }
                }
            }
            return;
        }

        case 'information_schema.schemata': {
            if (hints.schema_name !== undefined) {
                const s = catalog.getSchema(hints.schema_name);
                if (s) {
                    yield ['relational', s.name, 'postgres'];
                }
                return;
            }
            for (const s of catalog.schemas.values()) {
                yield ['relational', s.name, 'postgres'];
            }
            return;
        }

        case 'information_schema.tables': {
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (hints.table_name !== undefined) {
                    const t = s.tables.get(hints.table_name);
                    if (t) {
                        yield ['relational', s.name, t.name, t.isVirtual ? 'VIEW' : 'BASE TABLE'];
                    }
                    const v = s.views?.get(hints.table_name);
                    if (v) {
                        yield ['relational', s.name, v.name, 'VIEW'];
                    }
                } else {
                    for (const t of s.tables.values()) {
                        yield ['relational', s.name, t.name, t.isVirtual ? 'VIEW' : 'BASE TABLE'];
                    }
                    if (s.views) {
                        for (const v of s.views.values()) {
                            yield ['relational', s.name, v.name, 'VIEW'];
                        }
                    }
                }
            }
            return;
        }

        case 'information_schema.columns': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                const tablesIter = hints.table_name !== undefined
                    ? (s.tables.has(hints.table_name) ? [s.tables.get(hints.table_name)] : [])
                    : s.tables.values();

                for (const t of tablesIter) {
                    for (let i = 0; i < t.columns.length; i++) {
                        const col = t.columns[i];
                        if (hints.column_name !== undefined && col.name !== hints.column_name) continue;
                        yield _buildInfoSchemaColumnRow(dbName, s.name, t.name, col, i + 1, 'YES', catalog);
                    }
                }

                if (s.views) {
                    const viewsIter = hints.table_name !== undefined
                        ? (s.views.has(hints.table_name) ? [s.views.get(hints.table_name)] : [])
                        : s.views.values();
                    for (const v of viewsIter) {
                        for (let i = 0; i < v.columns.length; i++) {
                            const col = v.columns[i];
                            if (hints.column_name !== undefined && col.name !== hints.column_name) continue;
                            yield _buildInfoSchemaColumnRow(dbName, s.name, v.name, col, i + 1, 'NO', catalog);
                        }
                    }
                }
            }
            return;
        }

        case 'information_schema.table_constraints': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            for (const { schema, table } of _iterateUserTablesWithHints(catalog, hints.table_schema ?? hints.constraint_schema, hints.table_name)) {
                const pkCols = _getTablePkColumns(table);
                if (pkCols.length > 0) {
                    const name = _getPkIndexName(table);
                    if (_matchesConstraintHints(schema.name, name, 'PRIMARY KEY', hints)) {
                        yield [dbName, schema.name, name, dbName, schema.name, table.name, 'PRIMARY KEY', 'NO', 'NO', 'YES'];
                    }
                }
                for (const fk of table.foreignKeys || []) {
                    if (_matchesConstraintHints(schema.name, fk.name, 'FOREIGN KEY', hints)) {
                        yield [
                            dbName, schema.name, fk.name,
                            dbName, schema.name, table.name,
                            'FOREIGN KEY',
                            fk.deferrable ? 'YES' : 'NO',
                            fk.initiallyDeferred ? 'YES' : 'NO',
                            'YES'
                        ];
                    }
                }
                for (const idx of table.indexes.values()) {
                    if (!idx.unique) continue;
                    if (_matchesConstraintHints(schema.name, idx.name, 'UNIQUE', hints)) {
                        yield [dbName, schema.name, idx.name, dbName, schema.name, table.name, 'UNIQUE', 'NO', 'NO', 'YES'];
                    }
                }
                for (const chk of table.checkConstraints || []) {
                    if (_matchesConstraintHints(schema.name, chk.name, 'CHECK', hints)) {
                        yield [dbName, schema.name, chk.name, dbName, schema.name, table.name, 'CHECK', 'NO', 'NO', 'YES'];
                    }
                }
            }
            return;
        }

        case 'information_schema.key_column_usage': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            for (const { schema, table } of _iterateUserTablesWithHints(catalog, hints.table_schema ?? hints.constraint_schema, hints.table_name)) {
                const pkCols = _getTablePkColumns(table);
                if (pkCols.length > 0) {
                    const name = _getPkIndexName(table);
                    if (hints.constraint_name === undefined || name === hints.constraint_name) {
                        for (let i = 0; i < pkCols.length; i++) {
                            if (hints.column_name !== undefined && pkCols[i] !== hints.column_name) continue;
                            yield [dbName, schema.name, name, dbName, schema.name, table.name, pkCols[i], i + 1, null];
                        }
                    }
                }
                for (const fk of table.foreignKeys || []) {
                    if (hints.constraint_name !== undefined && fk.name !== hints.constraint_name) continue;
                    for (let i = 0; i < fk.columns.length; i++) {
                        if (hints.column_name !== undefined && fk.columns[i] !== hints.column_name) continue;
                        yield [dbName, schema.name, fk.name, dbName, schema.name, table.name, fk.columns[i], i + 1, i + 1];
                    }
                }
                for (const idx of table.indexes.values()) {
                    if (!idx.unique) continue;
                    if (hints.constraint_name !== undefined && idx.name !== hints.constraint_name) continue;
                    for (let i = 0; i < idx.columns.length; i++) {
                        if (hints.column_name !== undefined && idx.columns[i] !== hints.column_name) continue;
                        yield [dbName, schema.name, idx.name, dbName, schema.name, table.name, idx.columns[i], i + 1, null];
                    }
                }
            }
            return;
        }

        case 'information_schema.referential_constraints': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            for (const { schema, table } of _iterateUserTablesWithHints(catalog, hints.constraint_schema, undefined)) {
                for (const fk of table.foreignKeys || []) {
                    if (hints.constraint_name !== undefined && fk.name !== hints.constraint_name) continue;
                    const refSchema = fk.refSchema ?? schema.name;
                    const refTable = catalog.resolveTable(refSchema, fk.refTable);
                    const uniqueConName = _resolveReferencedUniqueConstraintName(refTable, fk.refColumns);
                    yield [
                        dbName,
                        schema.name,
                        fk.name,
                        uniqueConName ? dbName : null,
                        uniqueConName ? refSchema : null,
                        uniqueConName,
                        'NONE',
                        String(fk.onUpdate || 'NO ACTION').toUpperCase(),
                        String(fk.onDelete || 'NO ACTION').toUpperCase()
                    ];
                }
            }
            return;
        }

        case 'information_schema.constraint_column_usage': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            for (const { schema, table } of _iterateUserTablesWithHints(catalog, undefined, undefined)) {
                const pkCols = _getTablePkColumns(table);
                if (pkCols.length > 0) {
                    const name = _getPkIndexName(table);
                    for (const colName of pkCols) {
                        if (_matchesCcuHints(schema.name, table.name, colName, schema.name, name, hints)) {
                            yield [dbName, schema.name, table.name, colName, dbName, schema.name, name];
                        }
                    }
                }
                for (const fk of table.foreignKeys || []) {
                    const refSchema = fk.refSchema ?? schema.name;
                    for (const refCol of fk.refColumns || []) {
                        if (_matchesCcuHints(refSchema, fk.refTable, refCol, schema.name, fk.name, hints)) {
                            yield [dbName, refSchema, fk.refTable, refCol, dbName, schema.name, fk.name];
                        }
                    }
                }
                for (const idx of table.indexes.values()) {
                    if (!idx.unique) continue;
                    for (const colName of idx.columns) {
                        if (_matchesCcuHints(schema.name, table.name, colName, schema.name, idx.name, hints)) {
                            yield [dbName, schema.name, table.name, colName, dbName, schema.name, idx.name];
                        }
                    }
                }
                for (const chk of table.checkConstraints || []) {
                    const exprStr = String(formatDefaultExpr(chk.expression) ?? '');
                    for (const col of table.columns) {
                        const re = new RegExp(`\\b${col.name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'i');
                        if (re.test(exprStr)) {
                            if (_matchesCcuHints(schema.name, table.name, col.name, schema.name, chk.name, hints)) {
                                yield [dbName, schema.name, table.name, col.name, dbName, schema.name, chk.name];
                            }
                        }
                    }
                }
            }
            return;
        }

        case 'information_schema.check_constraints': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            for (const { schema, table } of _iterateUserTablesWithHints(catalog, hints.constraint_schema, undefined)) {
                for (const chk of table.checkConstraints || []) {
                    if (hints.constraint_name !== undefined && chk.name !== hints.constraint_name) continue;
                    yield [dbName, schema.name, chk.name, formatDefaultExpr(chk.expression) ?? ''];
                }
            }
            return;
        }

        case 'information_schema.views': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (!s.views) continue;
                const viewsIter = hints.table_name !== undefined
                    ? (s.views.has(hints.table_name) ? [s.views.get(hints.table_name)] : [])
                    : s.views.values();
                for (const v of viewsIter) {
                    yield [dbName, s.name, v.name, v.querySql ?? null, 'NONE', 'NO', 'NO', 'NO', 'NO', 'NO'];
                }
            }
            return;
        }

        case 'information_schema.sequences': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            if (!(catalog.sequences instanceof Map)) return;
            for (const [seqKey, seqState] of catalog.sequences.entries()) {
                const { schemaName: sName, seqName } = _splitSequenceKey(seqKey);
                if (hints.sequence_schema !== undefined && sName !== hints.sequence_schema) continue;
                if (hints.sequence_name !== undefined && seqName !== hints.sequence_name) continue;
                const inc = seqState?.increment ?? 1n;
                const minVal = seqState?.minValue ?? (inc > 0n ? 1n : -9223372036854775808n);
                const maxVal = seqState?.maxValue ?? (inc > 0n ? 9223372036854775807n : -1n);
                const startVal = seqState?.startValue ?? 1n;
                yield [
                    dbName,
                    sName,
                    seqName,
                    'bigint',
                    64,
                    2,
                    0,
                    String(startVal),
                    String(minVal),
                    String(maxVal),
                    String(inc),
                    seqState?.cycle ? 'YES' : 'NO'
                ];
            }
            return;
        }

        case 'information_schema.table_privileges': {
            const dbName = typeof catalog.getDatabaseName === 'function' ? catalog.getDatabaseName() : 'relational';
            const OWNER_TABLE_PRIVS = ['INSERT', 'SELECT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER'];
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (s.isVirtual) continue;
                const rels = [
                    ...(hints.table_name !== undefined
                        ? (s.tables.has(hints.table_name) ? [s.tables.get(hints.table_name)] : [])
                        : s.tables.values()),
                    ...(s.views
                        ? (hints.table_name !== undefined
                            ? (s.views.has(hints.table_name) ? [s.views.get(hints.table_name)] : [])
                            : s.views.values())
                        : [])
                ];
                for (const rel of rels) {
                    if (rel.isVirtual) continue;
                    const owner = rel.owner || 'postgres';
                    const emitted = new Set();
                    for (const priv of OWNER_TABLE_PRIVS) {
                        const keyStr = `${owner}:${priv}`;
                        emitted.add(keyStr);
                        if (hints.grantee !== undefined && owner !== hints.grantee) continue;
                        if (hints.privilege_type !== undefined && priv !== hints.privilege_type) continue;
                        yield [owner, owner, dbName, s.name, rel.name, priv, 'YES', priv === 'SELECT' ? 'YES' : 'NO'];
                    }
                    if (rel.acl instanceof Map) {
                        for (const [grantee, privSet] of rel.acl.entries()) {
                            const grantOpts = rel.grantOptions?.get(grantee);
                            for (const priv of privSet) {
                                const upperPriv = String(priv).toUpperCase();
                                const keyStr = `${grantee}:${upperPriv}`;
                                if (emitted.has(keyStr)) continue;
                                emitted.add(keyStr);
                                if (hints.grantee !== undefined && grantee !== hints.grantee) continue;
                                if (hints.privilege_type !== undefined && upperPriv !== hints.privilege_type) continue;
                                const isGrantable = grantOpts?.has(priv) ? 'YES' : 'NO';
                                yield [owner, grantee, dbName, s.name, rel.name, upperPriv, isGrantable, upperPriv === 'SELECT' ? 'YES' : 'NO'];
                            }
                        }
                    }
                }
            }
            return;
        }

        default:
            throw new Error(`Unknown virtual system table: ${key}`);
    }
}

function _splitSequenceKey(seqKey) {
    const str = String(seqKey);
    const dotIdx = str.indexOf('.');
    if (dotIdx === -1) {
        return { schemaName: 'public', seqName: str };
    }
    return { schemaName: str.slice(0, dotIdx), seqName: str.slice(dotIdx + 1) };
}

function _resolveSequenceOwnerName(catalog, seqKey) {
    const seqRec = catalog.sequences?.get?.(seqKey);
    if (seqRec?.owner) {
        return seqRec.owner;
    }
    for (const [sName, schema] of catalog.schemas.entries()) {
        if (schema.isVirtual) continue;
        for (const table of schema.tables.values()) {
            for (const col of table.columns || []) {
                if (col.isSerial) {
                    const candidate = col.sequenceName || `${sName}.${table.name}_${col.name}_seq`;
                    if (candidate === seqKey) {
                        return table.owner || 'postgres';
                    }
                }
            }
        }
    }
    return 'postgres';
}

function* _iterateUserTablesWithHints(catalog, schemaHint, tableHint) {
    let schemasIter = catalog.schemas.values();
    if (schemaHint !== undefined) {
        const s = catalog.getSchema(schemaHint);
        schemasIter = s ? [s] : [];
    }
    for (const schema of schemasIter) {
        if (schema.isVirtual) continue;
        if (tableHint !== undefined) {
            const table = schema.tables.get(tableHint);
            if (table && !table.isVirtual) {
                yield { schema, table };
            }
        } else {
            for (const table of schema.tables.values()) {
                if (!table.isVirtual) {
                    yield { schema, table };
                }
            }
        }
    }
}

function _matchesConstraintHints(schemaName, conName, conType, hints) {
    if (hints.constraint_schema !== undefined && schemaName !== hints.constraint_schema) return false;
    if (hints.constraint_name !== undefined && conName !== hints.constraint_name) return false;
    if (hints.constraint_type !== undefined && conType !== hints.constraint_type) return false;
    return true;
}

function _matchesCcuHints(tblSchema, tblName, colName, conSchema, conName, hints) {
    if (hints.table_schema !== undefined && tblSchema !== hints.table_schema) return false;
    if (hints.table_name !== undefined && tblName !== hints.table_name) return false;
    if (hints.column_name !== undefined && colName !== hints.column_name) return false;
    if (hints.constraint_schema !== undefined && conSchema !== hints.constraint_schema) return false;
    if (hints.constraint_name !== undefined && conName !== hints.constraint_name) return false;
    return true;
}

function _resolveReferencedUniqueConstraintName(refTable, refColumns) {
    if (!refTable || !Array.isArray(refColumns) || refColumns.length === 0) return null;
    const pkCols = _getTablePkColumns(refTable);
    if (pkCols.length === refColumns.length && pkCols.every((c, i) => c === refColumns[i])) {
        return _getPkIndexName(refTable);
    }
    for (const idx of refTable.indexes.values()) {
        if (idx.unique && idx.columns.length === refColumns.length && idx.columns.every((c, i) => c === refColumns[i])) {
            return idx.name;
        }
    }
    return pkCols.length > 0 ? _getPkIndexName(refTable) : null;
}

function _formatRelationAclArray(rel) {
    if (!rel?.acl || rel.acl.size === 0) {
        return null;
    }
    const entries = [];
    const owner = rel.owner || 'postgres';
    for (const [grantee, privs] of rel.acl.entries()) {
        if (privs.size > 0) {
            const rolePart = grantee === 'PUBLIC' ? '' : grantee;
            entries.push(`${rolePart}=${[...privs].sort().join(',')}/${owner}`);
        }
    }
    return entries.length > 0 ? new ArrayValue(entries, 'TEXT') : null;
}

function _buildInfoSchemaColumnRow(dbName, schemaName, tableName, col, ordinal, isUpdatable, catalog = null) {
    const upperType = (col.dataType || '').toUpperCase();
    const enumRec = (!SQL_TYPE_TO_PG_META.has(upperType)) ? catalog?.resolveEnumType?.(col.dataType) : null;
    const meta = getPgTypeMeta(col.dataType);
    const isCharType = ['CHAR', 'CHARACTER', 'BPCHAR', 'VARCHAR', 'CHARACTER VARYING'].includes(upperType);
    const charMaxLen = isCharType ? (col.maxLength ?? null) : null;
    let numPrecision = null;
    let numScale = null;
    let datetimePrecision = null;
    if (upperType === 'NUMERIC' || upperType === 'DECIMAL') {
        numPrecision = col.precision ?? col.maxLength ?? null;
        numScale = numPrecision !== null ? (col.scale ?? 0) : null;
    } else if (upperType === 'SMALLINT' || upperType === 'INT2') {
        numPrecision = 16;
        numScale = 0;
    } else if (upperType === 'INTEGER' || upperType === 'INT' || upperType === 'INT4') {
        numPrecision = 32;
        numScale = 0;
    } else if (upperType === 'BIGINT' || upperType === 'INT8') {
        numPrecision = 64;
        numScale = 0;
    } else if (upperType === 'REAL' || upperType === 'FLOAT4') {
        numPrecision = 24;
    } else if (['DOUBLE PRECISION', 'FLOAT', 'FLOAT8', 'DOUBLE'].includes(upperType)) {
        numPrecision = 53;
    } else if (upperType === 'DATE') {
        datetimePrecision = 0;
    } else if (['TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'].includes(upperType)) {
        datetimePrecision = 6;
    }
    return [
        dbName,
        schemaName,
        tableName,
        col.name,
        ordinal,
        isUpdatable === 'YES' ? getColumnDefaultDisplay(col, schemaName, tableName) : null,
        (isUpdatable === 'YES' && (col.notNull || col.primaryKey)) ? 'NO' : 'YES',
        enumRec ? 'USER-DEFINED' : col.dataType.toLowerCase(),
        charMaxLen,
        numPrecision,
        numScale,
        datetimePrecision,
        dbName,
        enumRec ? enumRec.schema : 'pg_catalog',
        enumRec ? enumRec.name : meta.typname,
        'NO',
        'NEVER',
        null,
        isUpdatable
    ];
}

function* _iterateAllTables(catalog) {
    for (const s of catalog.schemas.values()) {
        for (const t of s.tables.values()) {
            yield t;
        }
    }
}

function* _iterateAllTablesAndViews(catalog) {
    yield* _iterateAllTables(catalog);
    for (const s of catalog.schemas.values()) {
        if (s.views) {
            for (const v of s.views.values()) {
                yield v;
            }
        }
    }
}

function _resolveOwnerOid(catalog, ownerName) {
    if (!ownerName || ownerName === 'postgres') {
        return POSTGRES_ROLE_OID;
    }
    return (typeof catalog.getRole === 'function' ? catalog.getRole(ownerName)?.oid : null) ?? POSTGRES_ROLE_OID;
}

function _buildClassViewRow(catalog, schema, view) {
    return [
        view.oid,
        view.name,
        schema.oid,
        'v',
        0,
        view.columns.length,
        false,
        true,
        'p',
        _resolveOwnerOid(catalog, view.owner),
        0,
        0,
        0,
        false,
        false,
        false,
        false,
        null,
        _formatRelationAclArray(view),
        0,
        0
    ];
}

function _buildClassSequenceRow(catalog, schema, seqKey, seqName) {
    const owner = _resolveSequenceOwnerName(catalog, seqKey);
    const seqRec = catalog.sequences?.get?.(seqKey);
    return [
        seqRec?.oid ?? getSequenceOid(seqKey),
        seqName,
        schema.oid,
        'S',
        1,
        3,
        false,
        true,
        'p',
        _resolveOwnerOid(catalog, owner),
        0,
        1,
        0,
        false,
        false,
        false,
        false,
        null,
        null,
        0,
        0
    ];
}

function _matchesClassHints(relname, relnamespace, relkind, hints) {
    if (hints.relname !== undefined && relname !== hints.relname) return false;
    if (hints.relnamespace !== undefined && relnamespace !== hints.relnamespace) return false;
    if (hints.relkind !== undefined && relkind !== hints.relkind) return false;
    return true;
}

function _getTablePkColumns(table) {
    if (!table) return [];
    if (typeof table.getPrimaryKeyColumns === 'function') {
        return table.getPrimaryKeyColumns();
    }
    return table.primaryKey ? [table.primaryKey] : [];
}

function _getPkIndexName(table) {
    return table.primaryKeyConstraintName || `${table.name}_pkey`;
}

function _buildClassTableRow(catalog, schema, table) {
    const rowCount = table.isVirtual ? 0 : catalog.getRowCount(`${schema.name}.${table.name}`);
    return [
        table.oid,
        table.name,
        schema.oid,
        'r',
        rowCount,
        table.columns.length,
        table.indexes.size > 0,
        true,
        'p',
        _resolveOwnerOid(catalog, table.owner),
        0,
        0,
        table.checkConstraints?.length ?? 0,
        false,
        false,
        false,
        false,
        null,
        _formatRelationAclArray(table),
        0,
        0
    ];
}

function _buildClassIndexRow(catalog, schema, index, table = null) {
    const owningTable = table || schema.tables.get(index.tableName);
    return [
        index.oid,
        index.name,
        schema.oid,
        'i',
        0,
        index.columns.length,
        false,
        true,
        'p',
        _resolveOwnerOid(catalog, owningTable?.owner),
        BTREE_AM_OID,
        0,
        0,
        false,
        false,
        false,
        false,
        null,
        null,
        0,
        0
    ];
}

function _buildClassPkIndexRow(catalog, schema, table, pkName, keyCount) {
    return [
        getSyntheticPkIndexOid(table.oid),
        pkName,
        schema.oid,
        'i',
        0,
        keyCount,
        false,
        true,
        'p',
        _resolveOwnerOid(catalog, table.owner),
        BTREE_AM_OID,
        0,
        0,
        false,
        false,
        false,
        false,
        null,
        null,
        0,
        0
    ];
}

function _buildPgIndexRow(index, table) {
    const indkeyNums = table
        ? index.columns.map(colName => {
            const idx = table.columns.findIndex(c => c.name === colName);
            return idx >= 0 ? idx + 1 : 0;
        })
        : [];
    const pkCols = _getTablePkColumns(table);
    const isPrimary = Boolean(
        pkCols.length > 0 &&
        index.columns.length === pkCols.length &&
        pkCols.every((c, i) => index.columns[i] === c)
    );
    return [
        index.oid,
        table?.oid ?? null,
        index.columns.length,
        index.columns.length,
        Boolean(index.unique),
        isPrimary,
        true,
        new ArrayValue(indkeyNums, 'SMALLINT'),
        false,
        new ArrayValue(getIndexIndoptionArray(index), 'SMALLINT')
    ];
}

function _buildPgPkIndexRow(table, pkCols) {
    const indkeyNums = pkCols.map(colName => {
        const idx = table.columns.findIndex(c => c.name === colName);
        return idx >= 0 ? idx + 1 : 0;
    });
    return [
        getSyntheticPkIndexOid(table.oid),
        table.oid,
        pkCols.length,
        pkCols.length,
        true,
        true,
        true,
        new ArrayValue(indkeyNums, 'SMALLINT'),
        false,
        new ArrayValue(pkCols.map(() => 0), 'SMALLINT')
    ];
}

function* _iteratePgSettingsRows() {
    for (const key of Object.keys(GUC_DEFINITIONS).sort()) {
        const def = GUC_DEFINITIONS[key];
        const setting = defaultGucRegistry.get(key);
        const vartype = def.type === 'boolean' ? 'bool' : def.type;
        const context = def.readOnly ? 'internal' : 'user';
        yield [
            def.name,
            setting,
            null,
            'Client Connection Defaults',
            def.description,
            context,
            vartype,
            'default',
            def.defaultValue,
            def.defaultValue
        ];
    }
    for (const s of STATIC_PG_SETTINGS) {
        yield [
            s.name,
            s.setting,
            s.unit,
            s.category,
            s.short_desc,
            s.context,
            s.vartype,
            s.source,
            s.setting,
            s.setting
        ];
    }
}

function _buildTableConstraintRows(catalog, schema, table) {
    const rows = [];
    let slot = 0;

    const pkCols = _getTablePkColumns(table);
    if (pkCols.length > 0) {
        const pkAttnums = pkCols.map(c => table.columns.findIndex(col => col.name === c) + 1);
        rows.push([
            getConstraintOid(table.oid, slot++),
            _getPkIndexName(table),
            schema.oid,
            'p',
            false,
            false,
            true,
            table.oid,
            getSyntheticPkIndexOid(table.oid),
            0,
            ' ',
            ' ',
            ' ',
            new ArrayValue(pkAttnums, 'SMALLINT'),
            null
        ]);
    }

    for (const fk of table.foreignKeys || []) {
        const refSchema = fk.refSchema ?? schema.name;
        const refTable = catalog.resolveTable(refSchema, fk.refTable);
        const conkeyNums = fk.columns.map(c => table.columns.findIndex(col => col.name === c) + 1);
        const confkeyNums = refTable
            ? fk.refColumns.map(c => refTable.columns.findIndex(col => col.name === c) + 1)
            : null;
        const refPkIndexOid = refTable && _getTablePkColumns(refTable).length > 0
            ? getSyntheticPkIndexOid(refTable.oid)
            : 0;
        const upCode = FK_ACTION_TO_PG_CODE[String(fk.onUpdate || 'NO ACTION').toUpperCase()] || 'a';
        const delCode = FK_ACTION_TO_PG_CODE[String(fk.onDelete || 'NO ACTION').toUpperCase()] || 'a';
        rows.push([
            getConstraintOid(table.oid, slot++),
            fk.name,
            schema.oid,
            'f',
            Boolean(fk.deferrable),
            Boolean(fk.initiallyDeferred),
            true,
            table.oid,
            refPkIndexOid,
            refTable?.oid ?? 0,
            upCode,
            delCode,
            's',
            new ArrayValue(conkeyNums, 'SMALLINT'),
            confkeyNums ? new ArrayValue(confkeyNums, 'SMALLINT') : null
        ]);
    }

    for (const idx of table.indexes.values()) {
        if (!idx.unique) continue;
        const attnums = idx.columns.map(c => table.columns.findIndex(col => col.name === c) + 1);
        rows.push([
            getConstraintOid(table.oid, slot++),
            idx.name,
            schema.oid,
            'u',
            false,
            false,
            true,
            table.oid,
            idx.oid,
            0,
            ' ',
            ' ',
            ' ',
            new ArrayValue(attnums, 'SMALLINT'),
            null
        ]);
    }

    for (const chk of table.checkConstraints || []) {
        rows.push([
            getConstraintOid(table.oid, slot++),
            chk.name,
            schema.oid,
            'c',
            false,
            false,
            true,
            table.oid,
            0,
            0,
            ' ',
            ' ',
            ' ',
            null,
            null
        ]);
    }

    return rows;
}
