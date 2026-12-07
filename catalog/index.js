export { Catalog } from './Catalog.js';
export { TableDescriptor } from './TableDescriptor.js';
export { ViewDescriptor } from './ViewDescriptor.js';
export { ColumnDescriptor } from './ColumnDescriptor.js';
export {
    IndexDescriptor,
    INDOPTION_DESC,
    INDOPTION_NULLS_FIRST,
    INDEX_KEY_ENCODING_V1,
    INDEX_KEY_ENCODING_V2,
    normalizeIndexColumnDefinitions,
    getIndexColumnOption,
    formatIndexColumnDef,
    formatIndexColumnsDisplay,
    formatCreateIndexDefSql,
    getIndexIndoptionArray
} from './IndexDescriptor.js';
export { ConstraintDescriptor } from './ConstraintDescriptor.js';
export { SystemTables } from './SystemTables.js';
export { Statistics } from './Statistics.js';
export { SchemaDescriptor } from './SchemaDescriptor.js';
export {
    FIRST_NORMAL_OID,
    PG_CATALOG_OID,
    PUBLIC_SCHEMA_OID,
    INFORMATION_SCHEMA_OID,
    BTREE_AM_OID,
    POSTGRES_ROLE_OID,
    PK_INDEX_OID_OFFSET,
    CONSTRAINT_OID_OFFSET,
    ATTRDEF_OID_OFFSET,
    SEQUENCE_OID_OFFSET,
    DEFAULT_COLLATION_OID,
    C_COLLATION_OID,
    POSIX_COLLATION_OID,
    DEFAULT_TABLESPACE_OID,
    GLOBAL_TABLESPACE_OID,
    DATABASE_OID_BASE,
    WELL_KNOWN_SCHEMA_OIDS,
    BUILTIN_TYPE_OIDS,
    VIRTUAL_TABLE_OIDS,
    getWellKnownSchemaOid,
    isNormalOid,
    isSystemOid,
    getSyntheticPkIndexOid,
    getTableOidFromSyntheticPkIndexOid,
    getConstraintOid,
    decodeConstraintOid,
    getAttrdefOid,
    getSequenceOid
} from './oid.js';
export { streamVirtualTableRows, isVirtualSchemaName, getPgTypeMeta, getPgTypeMetaByOid } from './VirtualSystemTables.js';
