export { Catalog } from './Catalog.js';
export { TableDescriptor } from './TableDescriptor.js';
export { ViewDescriptor } from './ViewDescriptor.js';
export { ColumnDescriptor } from './ColumnDescriptor.js';
export { IndexDescriptor } from './IndexDescriptor.js';
export { ConstraintDescriptor } from './ConstraintDescriptor.js';
export { SystemTables } from './SystemTables.js';
export { Statistics } from './Statistics.js';
export { SchemaDescriptor } from './SchemaDescriptor.js';
export {
    FIRST_NORMAL_OID,
    PG_CATALOG_OID,
    PUBLIC_SCHEMA_OID,
    INFORMATION_SCHEMA_OID,
    WELL_KNOWN_SCHEMA_OIDS,
    BUILTIN_TYPE_OIDS,
    VIRTUAL_TABLE_OIDS,
    getWellKnownSchemaOid,
    isNormalOid,
    isSystemOid
} from './oid.js';
export { streamVirtualTableRows, isVirtualSchemaName } from './VirtualSystemTables.js';
