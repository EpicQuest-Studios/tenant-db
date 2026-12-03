import { loadModule, parseSync } from "@pgsql/parser/v18";
import { canonicalJson } from "../core/canonical-json.js";

await loadModule();

type PgNode = Record<string, unknown>;

function isNode(value: unknown): value is PgNode {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function parsePostgresAst(sql: string): PgNode {
  return parseSync(sql) as unknown as PgNode;
}

export function nodeChildren(value: unknown): unknown[] {
  if (Array.isArray(value)) return value;
  if (!isNode(value)) return [];
  return Object.values(value);
}

function stringNamePart(value: unknown): string | undefined {
  if (!isNode(value)) return undefined;
  const stringNode = value.String;
  if (!isNode(stringNode)) return undefined;
  return typeof stringNode.sval === "string" ? stringNode.sval.toLowerCase() : undefined;
}

/** Function names PostgreSQL itself proves cannot mutate session/server state in the
 * closed tenant profile. This mirrors the cross-language audited allowlist; all other
 * calls, including quoted and schema-qualified spellings, are unaudited and denied. */
const REVIEWED_TENANT_FUNCTIONS = new Set([
  "abs","acos","acosd","age","array_agg","array_append","array_cat","array_length","array_lower","array_ndims","array_position","array_positions","array_prepend","array_remove","array_replace","array_to_string","array_upper","ascii","asin","asind","atan","atan2","atan2d","atand","avg","bit_and","bit_count","bit_length","bit_or","bool_and","bool_or","boolxor_agg","btrim","cardinality","cbrt","ceil","ceiling","char_length","character_length","chr","clock_timestamp","coalesce","concat","concat_ws","corr","cos","cosd","cot","cotd","count","covar_pop","covar_samp","current_database","current_query","current_schema","current_schemas","current_setting","current_user","date_bin","date_part","date_trunc","degrees","div","encode","decode","every","exp","extract","factorial","floor","format","gcd","gen_random_uuid","greatest","grouping","initcap","json_agg","json_array_length","json_build_array","json_build_object","json_extract_path","json_extract_path_text","json_object","json_object_agg","json_strip_nulls","json_typeof","jsonb_agg","jsonb_array_length","jsonb_build_array","jsonb_build_object","jsonb_extract_path","jsonb_extract_path_text","jsonb_object","jsonb_object_agg","jsonb_path_exists","jsonb_path_match","jsonb_path_query","jsonb_path_query_array","jsonb_path_query_first","jsonb_strip_nulls","jsonb_typeof","lcm","least","left","length","ln","localtime","localtimestamp","log","log10","lower","lpad","ltrim","max","md5","min","mod","now","nullif","octet_length","overlay","parse_ident","pg_typeof","pi","position","power","quote_ident","quote_literal","quote_nullable","radians","random","regexp_replace","repeat","replace","reverse","right","round","row_number","rpad","rtrim","session_user","sha1","sha224","sha256","sha384","sha512","sign","sin","sind","split_part","sqrt","statement_timestamp","stddev","stddev_pop","stddev_samp","string_agg","string_to_array","strpos","substr","substring","sum","tan","tand","timeofday","timezone","to_ascii","to_char","to_date","to_hex","to_json","to_jsonb","to_number","to_regclass","to_timestamp","transaction_timestamp","translate","trim","trunc","unistr","upper","uuid_extract_timestamp","uuid_extract_version","var_pop","var_samp","variance","version","width_bucket","xmlagg",
]);

const EXPLICITLY_FORBIDDEN_FUNCTIONS = new Set([
  "set_config","pg_advisory_lock","pg_advisory_lock_shared","pg_advisory_unlock","pg_advisory_unlock_all","pg_advisory_unlock_shared","pg_advisory_xact_lock","pg_advisory_xact_lock_shared","pg_try_advisory_lock","pg_try_advisory_lock_shared","pg_try_advisory_xact_lock","pg_try_advisory_xact_lock_shared","pg_cancel_backend","pg_terminate_backend","pg_reload_conf","pg_rotate_logfile","pg_read_file","pg_read_binary_file","pg_stat_file","pg_ls_dir","pg_ls_logdir","pg_ls_waldir","pg_ls_archive_statusdir","pg_ls_tmpdir","lo_import","lo_export","lo_unlink","pg_sleep","pg_notify","pg_create_restore_point","pg_switch_wal","pg_backup_start","pg_backup_stop","pg_promote","pg_log_backend_memory_contexts",
]);

const FORBIDDEN_NODE_KINDS = new Set([
  "VariableSetStmt","VariableResetStmt","TransactionStmt","DoStmt","CopyStmt","CallStmt","ExecuteStmt","PrepareStmt","DeallocateStmt","DiscardStmt","LockStmt","ListenStmt","NotifyStmt","UnlistenStmt","VacuumStmt","AnalyzeStmt","CheckpointStmt","ClusterStmt","ReindexStmt","CreateStmt","CreateTableAsStmt","AlterTableStmt","DropStmt","GrantStmt","RevokeStmt","TruncateStmt","CommentStmt","SecLabelStmt","CreateRoleStmt","AlterRoleStmt","DropRoleStmt","CreateSchemaStmt","CreateFunctionStmt","CreateExtensionStmt","AlterExtensionStmt","CreatePolicyStmt","AlterPolicyStmt","DropOwnedStmt","ReassignOwnedStmt",
]);

export interface SqlAdmissionIssue {
  readonly kind: "statement-kind" | "select-into" | "function" | "operator" | "forbidden-node";
  readonly detail: string;
}

/** Recursively inspect a pg_query AST. Constants are inert; every function node is
 * checked before descending so quoted identifiers, pg_catalog qualification, nested
 * CTEs, sublinks, expressions in returning clauses, and DML-in-CTE cannot smuggle a
 * forbidden call past the boundary. */
export function inspectPostgresTenantSqlAst(value: unknown, issue?: (item: SqlAdmissionIssue) => void): SqlAdmissionIssue | undefined {
  const report = (item: SqlAdmissionIssue): SqlAdmissionIssue => {
    issue?.(item);
    return item;
  };
  if (Array.isArray(value)) {
    for (const child of value) {
      const found = inspectPostgresTenantSqlAst(child, issue);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  if (!isNode(value)) return undefined;
  for (const [kind, body] of Object.entries(value)) {
    if (FORBIDDEN_NODE_KINDS.has(kind)) return report({ kind: "forbidden-node", detail: kind });
    if (kind === "FuncCall" && isNode(body)) {
      const names = Array.isArray(body.funcname) ? body.funcname.map(stringNamePart).filter((part): part is string => part !== undefined) : [];
      const name = names.at(-1) ?? "";
      if (name.length === 0 || EXPLICITLY_FORBIDDEN_FUNCTIONS.has(name) || !REVIEWED_TENANT_FUNCTIONS.has(name)) {
        return report({ kind: "function", detail: name || "<malformed>" });
      }
      for (const qualifier of names.slice(0, -1)) {
        if (qualifier !== "pg_catalog") return report({ kind: "function", detail: `${qualifier}.${name}` });
      }
    }
    if (kind === "A_Expr" && isNode(body) && Array.isArray(body.name)) {
      for (const part of body.name.map(stringNamePart)) {
        if (part !== undefined && part.includes(".")) return report({ kind: "operator", detail: part });
      }
    }
    const found = inspectPostgresTenantSqlAst(body, issue);
    if (found !== undefined) return found;
  }
  return undefined;
}

export function statementNodes(ast: PgNode): readonly PgNode[] {
  if (!Array.isArray(ast.stmts)) return [];
  return ast.stmts.map((entry) => isNode(entry) && isNode(entry.stmt) ? entry.stmt : {}).filter((entry) => Object.keys(entry).length !== 0);
}

function stripLocations(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(stripLocations);
  if (!isNode(value)) return value;
  const out: Record<string, unknown> = {};
  for (const [key, child] of Object.entries(value)) {
    if (key === "location" || key === "stmt_len" || key === "stmt_location") continue;
    out[key] = stripLocations(child);
  }
  return out;
}

function typeNameIsText(typeName: unknown): boolean {
  if (!isNode(typeName) || !Array.isArray(typeName.names)) return false;
  const parts = typeName.names.map(stringNamePart).filter((part): part is string => part !== undefined);
  return (parts.length === 1 && parts[0] === "text") || (parts.length === 2 && parts[0] === "pg_catalog" && parts[1] === "text");
}

function normalizeColumnRef(node: PgNode): void {
  const ref = node.ColumnRef;
  if (!isNode(ref) || !Array.isArray(ref.fields) || ref.fields.length < 2) return;
  const parts = ref.fields.map(stringNamePart);
  const last = parts.at(-1);
  if (last === undefined) return;
  ref.fields = [{ String: { sval: last } }];
}

function normalizeNoopCasts(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(normalizeNoopCasts);
  if (!isNode(value)) return value;
  const out: Record<string, unknown> = {};
  for (const [key, child] of Object.entries(value)) {
    if (key === "TypeCast" && isNode(child) && typeNameIsText(child.typeName)) {
      const inner = normalizeNoopCasts(child.arg);
      // Explicit text casts on unknown string constants or current_setting(text,bool)
      // are pg_get_expr decoration, not semantic differences. Outer casts such as
      // ::uuid remain significant and are intentionally preserved.
      if (isNode(inner) && (inner.A_Const !== undefined || inner.FuncCall !== undefined)) return inner;
    }
    out[key] = normalizeNoopCasts(child);
  }
  normalizeColumnRef(out);
  return out;
}

/** Parse and normalize a scalar SQL expression using PostgreSQL's grammar. The
 * normalizer removes only lossless deparse decorations (locations, redundant text
 * casts, and table qualification), never constants/operators/functions. */
export function normalizedPostgresExpression(expression: string): string | undefined {
  try {
    const ast = parsePostgresAst(`SELECT ${expression}`);
    const statements = statementNodes(ast);
    if (statements.length !== 1) return undefined;
    const select = statements[0]!.SelectStmt;
    if (!isNode(select) || !Array.isArray(select.targetList) || select.targetList.length !== 1) return undefined;
    const target = select.targetList[0];
    if (!isNode(target) || !isNode(target.ResTarget)) return undefined;
    const normalized = normalizeNoopCasts(stripLocations(target.ResTarget.val));
    return canonicalJson(normalized as never);
  } catch {
    return undefined;
  }
}
