// The C functions that the generated Swift and Kotlin call. Written by `generate.py`.
#include "boundary.h"

EXPORT void* uniffi_syncbase_ffi_fn_clone_syncbasenativeengine(void* ptr, RustCallStatus *status) { (void)status; return sbffi_clone(ptr); }
EXPORT void uniffi_syncbase_ffi_fn_free_syncbasenativeengine(void* ptr, RustCallStatus *status) { (void)status; sbffi_free(ptr, OP_DROP_ENGINE); }
EXPORT void* uniffi_syncbase_ffi_fn_constructor_syncbasenativeengine_open(RustBuffer schema_json, RustBuffer storage_dir, RustCallStatus *status) { return (void *)(uintptr_t)sbffi_call(OP_OPEN, NULL, &(struct args){.a = schema_json, .b = storage_dir}, status).n; }
EXPORT void* uniffi_syncbase_ffi_fn_constructor_syncbasenativeengine_open_with_commands(RustBuffer schema_json, RustBuffer storage_dir, RustBuffer commands_json, RustBuffer handled, RustBuffer handler, RustCallStatus *status) { return (void *)(uintptr_t)sbffi_call(OP_OPEN_WITH_COMMANDS, NULL, &(struct args){.a = schema_json, .b = storage_dir, .c = commands_json, .d = handled, .e = handler}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_aggregate_in_overlay_json(void* ptr, RustBuffer overlay, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return sbffi_call(OP_AGGREGATE_IN_OVERLAY_JSON, ptr, &(struct args){.a = overlay, .b = spec_json, .c = filter_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_aggregate_json(void* ptr, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return sbffi_call(OP_AGGREGATE_JSON, ptr, &(struct args){.a = spec_json, .b = filter_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_local(void* ptr, RustBuffer client_event_id, RustBuffer op_json, RustCallStatus *status) { return sbffi_call(OP_APPLY_LOCAL, ptr, &(struct args){.a = client_event_id, .b = op_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_local_to_overlay(void* ptr, RustBuffer name, RustBuffer client_event_id, RustBuffer op_json, RustCallStatus *status) { return sbffi_call(OP_APPLY_LOCAL_TO_OVERLAY, ptr, &(struct args){.a = name, .b = client_event_id, .c = op_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_apply_server_batch(void* ptr, RustBuffer batch_json, RustCallStatus *status) { return sbffi_call(OP_APPLY_SERVER_BATCH, ptr, &(struct args){.a = batch_json}, status).buffer; }
EXPORT void* uniffi_syncbase_ffi_fn_method_syncbasenativeengine_begin_load(void* ptr, RustCallStatus *status) { return (void *)(uintptr_t)sbffi_call(OP_BEGIN_LOAD, ptr, &(struct args){0}, status).n; }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_clear(void* ptr, RustCallStatus *status) { sbffi_call(OP_CLEAR, ptr, &(struct args){0}, status); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_compact_all(void* ptr, uint64_t tombstone_watermark, RustCallStatus *status) { return sbffi_call(OP_COMPACT_ALL, ptr, &(struct args){.n = {tombstone_watermark}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_confirm_groups(void* ptr, RustBuffer given, RustCallStatus *status) { return sbffi_call(OP_CONFIRM_GROUPS, ptr, &(struct args){.a = given}, status).buffer; }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_count_query_in_overlay_json(void* ptr, RustBuffer overlay, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return (uint64_t)sbffi_call(OP_COUNT_QUERY_IN_OVERLAY_JSON, ptr, &(struct args){.a = overlay, .b = spec_json, .c = filter_json}, status).n; }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_count_query_json(void* ptr, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return (uint64_t)sbffi_call(OP_COUNT_QUERY_JSON, ptr, &(struct args){.a = spec_json, .b = filter_json}, status).n; }
EXPORT int8_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_covers_groups(void* ptr, RustBuffer given, RustCallStatus *status) { return (int8_t)sbffi_call(OP_COVERS_GROUPS, ptr, &(struct args){.a = given}, status).n; }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_create_overlay(void* ptr, RustBuffer name, int8_t from_optimistic, RustCallStatus *status) { sbffi_call(OP_CREATE_OVERLAY, ptr, &(struct args){.a = name, .n = {from_optimistic != 0}}, status); }
EXPORT int8_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_discard_overlay(void* ptr, RustBuffer name, RustCallStatus *status) { return (int8_t)sbffi_call(OP_DISCARD_OVERLAY, ptr, &(struct args){.a = name}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_evict_rows(void* ptr, RustBuffer keys_json, RustCallStatus *status) { return sbffi_call(OP_EVICT_ROWS, ptr, &(struct args){.a = keys_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_explain_in_overlay_json(void* ptr, RustBuffer overlay, RustBuffer spec_json, RustBuffer filter_json, int8_t analyze, RustCallStatus *status) { return sbffi_call(OP_EXPLAIN_IN_OVERLAY_JSON, ptr, &(struct args){.a = overlay, .b = spec_json, .c = filter_json, .n = {analyze != 0}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_explain_json(void* ptr, RustBuffer spec_json, RustBuffer filter_json, int8_t analyze, RustCallStatus *status) { return sbffi_call(OP_EXPLAIN_JSON, ptr, &(struct args){.a = spec_json, .b = filter_json, .n = {analyze != 0}}, status).buffer; }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_finish_load(void* ptr, void* load, RustCallStatus *status) { sbffi_call(OP_FINISH_LOAD, ptr, &(struct args){.n = {(uintptr_t)load}}, status); sbffi_free(load, OP_DROP_ENGINE); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_flush_l0(void* ptr, RustCallStatus *status) { return sbffi_call(OP_FLUSH_L0, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_get(void* ptr, RustBuffer model, RustBuffer id, RustCallStatus *status) { return sbffi_call_get(ptr, model, id, status); }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_head_seq(void* ptr, RustCallStatus *status) { (void)status; uint64_t n = (uint64_t)sbffi_number(ptr, 1); sbffi_free(ptr, OP_DROP_ENGINE); return n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_held_slices(void* ptr, RustCallStatus *status) { return sbffi_call(OP_HELD_SLICES, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_hydrate_rows(void* ptr, RustBuffer rows_json, RustBuffer head_seq, RustCallStatus *status) { return sbffi_call(OP_HYDRATE_ROWS, ptr, &(struct args){.a = rows_json, .b = head_seq}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_hydrate_slice(void* ptr, RustBuffer slice, RustBuffer rows_json, uint64_t token, RustCallStatus *status) { return sbffi_call(OP_HYDRATE_SLICE, ptr, &(struct args){.a = slice, .b = rows_json, .n = {token}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_instant_models(void* ptr, RustCallStatus *status) { return sbffi_call(OP_INSTANT_MODELS, ptr, &(struct args){0}, status).buffer; }
EXPORT int8_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_is_complete(void* ptr, RustCallStatus *status) { return (int8_t)sbffi_call_short(OP_IS_COMPLETE, ptr, &(struct args){0}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_list_overlays(void* ptr, RustCallStatus *status) { return sbffi_call(OP_LIST_OVERLAYS, ptr, &(struct args){0}, status).buffer; }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_load_snapshot(void* ptr, RustBuffer rows_json, uint64_t head_seq, RustBuffer partitions_json, RustBuffer groups, RustCallStatus *status) { sbffi_call(OP_LOAD_SNAPSHOT, ptr, &(struct args){.a = rows_json, .b = partitions_json, .c = groups, .n = {head_seq}}, status); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_next_writes(void* ptr, uint64_t after, RustCallStatus *status) { return sbffi_call_short(OP_NEXT_WRITES, ptr, &(struct args){.n = {after}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_note(void* ptr, RustCallStatus *status) { return sbffi_call(OP_NOTE, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_partition_seqs(void* ptr, RustCallStatus *status) { return sbffi_call_short(OP_PARTITION_SEQS, ptr, &(struct args){0}, status).buffer; }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_pending_count(void* ptr, RustCallStatus *status) { return (uint64_t)sbffi_call_short(OP_PENDING_COUNT, ptr, &(struct args){0}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_pending_mutations_json(void* ptr, RustCallStatus *status) { return sbffi_call(OP_PENDING_MUTATIONS_JSON, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_promote_overlay(void* ptr, RustBuffer name, RustCallStatus *status) { return sbffi_call(OP_PROMOTE_OVERLAY, ptr, &(struct args){.a = name}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_purge_unauthorized_rows(void* ptr, RustBuffer allowed_groups, RustCallStatus *status) { return sbffi_call(OP_PURGE_UNAUTHORIZED_ROWS, ptr, &(struct args){.a = allowed_groups}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_query_in_overlay_json(void* ptr, RustBuffer overlay, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return sbffi_call(OP_QUERY_IN_OVERLAY_JSON, ptr, &(struct args){.a = overlay, .b = spec_json, .c = filter_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_query_json(void* ptr, RustBuffer spec_json, RustBuffer filter_json, RustCallStatus *status) { return sbffi_call(OP_QUERY_JSON, ptr, &(struct args){.a = spec_json, .b = filter_json}, status).buffer; }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_read_token(void* ptr, RustCallStatus *status) { return (uint64_t)sbffi_call(OP_READ_TOKEN, ptr, &(struct args){0}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_index(void* ptr, RustBuffer model, RustBuffer index_name, RustBuffer key_value, RustCallStatus *status) { return sbffi_call(OP_SCAN_INDEX, ptr, &(struct args){.a = model, .b = index_name, .c = key_value}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_index_range(void* ptr, RustBuffer model, RustBuffer index_name, RustBuffer min_key, RustBuffer max_key, int8_t inclusive_min, int8_t inclusive_max, RustBuffer limit, int8_t descending, RustCallStatus *status) { return sbffi_call(OP_SCAN_INDEX_RANGE, ptr, &(struct args){.a = model, .b = index_name, .c = min_key, .d = max_key, .e = limit, .n = {inclusive_min != 0, inclusive_max != 0, descending != 0}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_scan_model(void* ptr, RustBuffer model, RustCallStatus *status) { return sbffi_call(OP_SCAN_MODEL, ptr, &(struct args){.a = model}, status).buffer; }
EXPORT uint32_t uniffi_syncbase_ffi_fn_method_syncbasenativeengine_schema_version(void* ptr, RustCallStatus *status) { (void)status; uint32_t n = (uint32_t)sbffi_number(ptr, 0); sbffi_free(ptr, OP_DROP_ENGINE); return n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_search_full_text(void* ptr, RustBuffer model, RustBuffer field_name, RustBuffer query, RustBuffer limit, RustCallStatus *status) { return sbffi_call(OP_SEARCH_FULL_TEXT, ptr, &(struct args){.a = model, .b = field_name, .c = query, .d = limit}, status).buffer; }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_set_note(void* ptr, RustBuffer note, RustCallStatus *status) { sbffi_call(OP_SET_NOTE, ptr, &(struct args){.a = note}, status); }
EXPORT void uniffi_syncbase_ffi_fn_method_syncbasenativeengine_set_schema_version(void* ptr, uint32_t version, RustCallStatus *status) { sbffi_call(OP_SET_SCHEMA_VERSION, ptr, &(struct args){.n = {version}}, status); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_take_dropped_writes(void* ptr, RustCallStatus *status) { return sbffi_call_short(OP_TAKE_DROPPED_WRITES, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_syncbasenativeengine_take_id_clashes(void* ptr, RustCallStatus *status) { return sbffi_call_short(OP_TAKE_ID_CLASHES, ptr, &(struct args){0}, status).buffer; }
EXPORT void* uniffi_syncbase_ffi_fn_clone_yrsdocument(void* ptr, RustCallStatus *status) { (void)status; return sbffi_clone(ptr); }
EXPORT void uniffi_syncbase_ffi_fn_free_yrsdocument(void* ptr, RustCallStatus *status) { (void)status; sbffi_free(ptr, OP_DROP_DOC); }
EXPORT void* uniffi_syncbase_ffi_fn_constructor_yrsdocument_from_update(RustBuffer update, RustCallStatus *status) { return (void *)(uintptr_t)sbffi_call(OP_DOC_FROM_UPDATE, NULL, &(struct args){.a = update}, status).n; }
EXPORT void* uniffi_syncbase_ffi_fn_constructor_yrsdocument_new(RustCallStatus *status) { return sbffi_new_document(status); }
EXPORT void uniffi_syncbase_ffi_fn_method_yrsdocument_apply_update(void* ptr, RustBuffer update, RustCallStatus *status) { sbffi_call(OP_DOC_APPLY_UPDATE, ptr, &(struct args){.a = update}, status); }
EXPORT uint64_t uniffi_syncbase_ffi_fn_method_yrsdocument_client_id(void* ptr, RustCallStatus *status) { return (uint64_t)sbffi_call(OP_DOC_CLIENT_ID, ptr, &(struct args){0}, status).n; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_delete_text(void* ptr, RustBuffer field, uint32_t index, uint32_t len, RustCallStatus *status) { return sbffi_call(OP_DOC_DELETE_TEXT, ptr, &(struct args){.a = field, .n = {index, len}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_encode_diff(void* ptr, RustBuffer remote_state_vector, RustCallStatus *status) { return sbffi_call_vector(OP_DOC_ENCODE_DIFF, ptr, remote_state_vector, status); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_encode_state_as_update(void* ptr, RustCallStatus *status) { return sbffi_call(OP_DOC_ENCODE_STATE_AS_UPDATE, ptr, &(struct args){0}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_encode_state_vector(void* ptr, RustCallStatus *status) { return sbffi_call_vector(OP_DOC_ENCODE_STATE_VECTOR, ptr, (RustBuffer){0}, status); }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_get_text(void* ptr, RustBuffer field, RustCallStatus *status) { return sbffi_call(OP_DOC_GET_TEXT, ptr, &(struct args){.a = field}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_get_xml_fragment_json(void* ptr, RustBuffer field, RustCallStatus *status) { return sbffi_call(OP_DOC_GET_XML_FRAGMENT_JSON, ptr, &(struct args){.a = field}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_get_xml_fragment_plain_text(void* ptr, RustBuffer field, RustCallStatus *status) { return sbffi_call(OP_DOC_GET_XML_FRAGMENT_PLAIN_TEXT, ptr, &(struct args){.a = field}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_insert_text(void* ptr, RustBuffer field, uint32_t index, RustBuffer chunk, RustCallStatus *status) { return sbffi_call(OP_DOC_INSERT_TEXT, ptr, &(struct args){.a = field, .b = chunk, .n = {index}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_set_text(void* ptr, RustBuffer field, RustBuffer value, RustCallStatus *status) { return sbffi_call(OP_DOC_SET_TEXT, ptr, &(struct args){.a = field, .b = value}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_delete_children(void* ptr, RustBuffer field, RustBuffer parent_path, uint32_t index, uint32_t len, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_DELETE_CHILDREN, ptr, &(struct args){.a = field, .b = parent_path, .n = {index, len}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_insert_nodes_json(void* ptr, RustBuffer field, RustBuffer parent_path, uint32_t index, RustBuffer nodes_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_INSERT_NODES_JSON, ptr, &(struct args){.a = field, .b = parent_path, .c = nodes_json, .n = {index}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_relative_position_json(void* ptr, RustBuffer field, RustBuffer path, uint32_t index, int8_t assoc, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_RELATIVE_POSITION_JSON, ptr, &(struct args){.a = field, .b = path, .n = {index, assoc < 0}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_replace_fragment_json(void* ptr, RustBuffer field, RustBuffer nodes_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_REPLACE_FRAGMENT_JSON, ptr, &(struct args){.a = field, .b = nodes_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_resolve_relative_position_json(void* ptr, RustBuffer field, RustBuffer rel_pos_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_RESOLVE_RELATIVE_POSITION_JSON, ptr, &(struct args){.a = field, .b = rel_pos_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_set_element_attr(void* ptr, RustBuffer field, RustBuffer path, RustBuffer key, RustBuffer value_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_SET_ELEMENT_ATTR, ptr, &(struct args){.a = field, .b = path, .c = key, .d = value_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_delete(void* ptr, RustBuffer field, RustBuffer path, uint32_t index, uint32_t len, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_TEXT_DELETE, ptr, &(struct args){.a = field, .b = path, .n = {index, len}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_format(void* ptr, RustBuffer field, RustBuffer path, uint32_t index, uint32_t len, RustBuffer marks_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_TEXT_FORMAT, ptr, &(struct args){.a = field, .b = path, .c = marks_json, .n = {index, len}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_yrsdocument_xml_text_insert(void* ptr, RustBuffer field, RustBuffer path, uint32_t index, RustBuffer chunk, RustBuffer marks_json, RustCallStatus *status) { return sbffi_call(OP_DOC_XML_TEXT_INSERT, ptr, &(struct args){.a = field, .b = path, .c = chunk, .d = marks_json, .n = {index}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_client_mutations_from_engine(RustBuffer pending_json, RustCallStatus *status) { return sbffi_call(OP_CLIENT_MUTATIONS_FROM_ENGINE, NULL, &(struct args){.a = pending_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_client_query_result_from_engine(RustBuffer result_json, RustBuffer model, RustCallStatus *status) { return sbffi_call(OP_CLIENT_QUERY_RESULT_FROM_ENGINE, NULL, &(struct args){.a = result_json, .b = model}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_client_rows_from_engine(RustBuffer rows_json, RustCallStatus *status) { return sbffi_call(OP_CLIENT_ROWS_FROM_ENGINE, NULL, &(struct args){.a = rows_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_decode_wire_json(RustBuffer bytes, RustCallStatus *status) { return sbffi_call(OP_DECODE_WIRE_JSON, NULL, &(struct args){.a = bytes}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_encode_wire_json(RustBuffer json, RustCallStatus *status) { return sbffi_call(OP_ENCODE_WIRE_JSON, NULL, &(struct args){.a = json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_engine_batch_from_server(RustBuffer batch_json, uint64_t head_seq, RustCallStatus *status) { return sbffi_call(OP_ENGINE_BATCH_FROM_SERVER, NULL, &(struct args){.a = batch_json, .n = {head_seq}}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_engine_op_from_client(RustBuffer op_json, RustCallStatus *status) { return sbffi_call(OP_ENGINE_OP_FROM_CLIENT, NULL, &(struct args){.a = op_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_engine_query_spec_from_client(RustBuffer spec_json, RustCallStatus *status) { return sbffi_call(OP_ENGINE_QUERY_SPEC_FROM_CLIENT, NULL, &(struct args){.a = spec_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_engine_rows_from_server(RustBuffer rows_json, RustCallStatus *status) { return sbffi_call(OP_ENGINE_ROWS_FROM_SERVER, NULL, &(struct args){.a = rows_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_eval_declarative_command(RustBuffer cmd_ir_json, RustBuffer current_row_json, RustBuffer payload_json, RustCallStatus *status) { return sbffi_call(OP_EVAL_DECLARATIVE_COMMAND, NULL, &(struct args){.a = cmd_ir_json, .b = current_row_json, .c = payload_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_eval_sync_groups(RustBuffer templates_json, RustBuffer row_json, RustCallStatus *status) { return sbffi_call(OP_EVAL_SYNC_GROUPS, NULL, &(struct args){.a = templates_json, .b = row_json}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_merge_builtin_crdt(RustBuffer codec_name, RustBuffer updates, RustCallStatus *status) { return sbffi_call(OP_MERGE_BUILTIN_CRDT, NULL, &(struct args){.a = codec_name, .b = updates}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_merge_yrs_updates(RustBuffer updates, RustCallStatus *status) { return sbffi_call(OP_MERGE_YRS_UPDATES, NULL, &(struct args){.a = updates}, status).buffer; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_func_schema_json_from_lockfile(RustBuffer lockfile_json, RustCallStatus *status) { return sbffi_call(OP_SCHEMA_JSON_FROM_LOCKFILE, NULL, &(struct args){.a = lockfile_json}, status).buffer; }
EXPORT uint32_t uniffi_syncbase_ffi_fn_func_subscription_hash(RustBuffer model, RustBuffer index_name, RustBuffer key_value, RustCallStatus *status) { return (uint32_t)sbffi_call(OP_SUBSCRIPTION_HASH, NULL, &(struct args){.a = model, .b = index_name, .c = key_value}, status).n; }

// UniFFI's checks that the sources and the library have the same interface.
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_client_mutations_from_engine(void) { return 27379; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_client_query_result_from_engine(void) { return 5687; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_client_rows_from_engine(void) { return 33564; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_decode_wire_json(void) { return 45947; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_encode_wire_json(void) { return 8137; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_engine_batch_from_server(void) { return 50449; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_engine_op_from_client(void) { return 41750; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_engine_query_spec_from_client(void) { return 49372; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_engine_rows_from_server(void) { return 30476; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_eval_declarative_command(void) { return 4712; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_eval_sync_groups(void) { return 37011; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_merge_builtin_crdt(void) { return 42175; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_merge_yrs_updates(void) { return 29291; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_schema_json_from_lockfile(void) { return 13263; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_func_subscription_hash(void) { return 18135; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_nativecommandhandler_apply(void) { return 64215; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_aggregate_in_overlay_json(void) { return 1789; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_aggregate_json(void) { return 46408; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_apply_local(void) { return 55220; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_apply_local_to_overlay(void) { return 37198; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_apply_server_batch(void) { return 9767; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_begin_load(void) { return 59270; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_clear(void) { return 39349; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_compact_all(void) { return 52160; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_confirm_groups(void) { return 58686; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_count_query_in_overlay_json(void) { return 15391; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_count_query_json(void) { return 4111; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_covers_groups(void) { return 8780; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_create_overlay(void) { return 28003; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_discard_overlay(void) { return 17944; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_evict_rows(void) { return 31129; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_explain_in_overlay_json(void) { return 39127; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_explain_json(void) { return 48003; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_finish_load(void) { return 64799; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_flush_l0(void) { return 45865; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_get(void) { return 64673; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_head_seq(void) { return 15234; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_held_slices(void) { return 32777; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_hydrate_rows(void) { return 52163; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_hydrate_slice(void) { return 6336; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_instant_models(void) { return 48694; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_is_complete(void) { return 58829; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_list_overlays(void) { return 4750; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_load_snapshot(void) { return 7988; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_next_writes(void) { return 20654; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_note(void) { return 34957; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_partition_seqs(void) { return 2839; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_pending_count(void) { return 59614; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_pending_mutations_json(void) { return 33901; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_promote_overlay(void) { return 41208; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_purge_unauthorized_rows(void) { return 51409; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_query_in_overlay_json(void) { return 63802; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_query_json(void) { return 33095; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_read_token(void) { return 61614; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_scan_index(void) { return 29904; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_scan_index_range(void) { return 44197; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_scan_model(void) { return 139; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_schema_version(void) { return 29738; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_search_full_text(void) { return 34632; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_set_note(void) { return 18560; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_set_schema_version(void) { return 48762; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_take_dropped_writes(void) { return 4861; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_syncbasenativeengine_take_id_clashes(void) { return 758; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_apply_update(void) { return 44927; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_client_id(void) { return 17504; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_delete_text(void) { return 7769; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_encode_diff(void) { return 32868; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_encode_state_as_update(void) { return 24087; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_encode_state_vector(void) { return 58106; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_get_text(void) { return 26954; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_get_xml_fragment_json(void) { return 21858; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_get_xml_fragment_plain_text(void) { return 6410; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_insert_text(void) { return 44251; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_set_text(void) { return 43887; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_delete_children(void) { return 7935; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_insert_nodes_json(void) { return 52282; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_relative_position_json(void) { return 56680; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_replace_fragment_json(void) { return 55801; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_resolve_relative_position_json(void) { return 57338; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_set_element_attr(void) { return 56801; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_text_delete(void) { return 23256; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_text_format(void) { return 37455; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_method_yrsdocument_xml_text_insert(void) { return 1636; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_constructor_syncbasenativeengine_open(void) { return 28625; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_constructor_syncbasenativeengine_open_with_commands(void) { return 15205; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_constructor_yrsdocument_from_update(void) { return 42890; }
EXPORT uint16_t uniffi_syncbase_ffi_checksum_constructor_yrsdocument_new(void) { return 58347; }

// For asynchronous functions, of which there are none: nothing makes a future, so nothing calls these.
EXPORT void ffi_syncbase_ffi_rust_future_poll_u8(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_u8(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_u8(uint64_t handle) { (void)handle; }
EXPORT uint8_t ffi_syncbase_ffi_rust_future_complete_u8(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_i8(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_i8(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_i8(uint64_t handle) { (void)handle; }
EXPORT int8_t ffi_syncbase_ffi_rust_future_complete_i8(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_u16(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_u16(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_u16(uint64_t handle) { (void)handle; }
EXPORT uint16_t ffi_syncbase_ffi_rust_future_complete_u16(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_i16(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_i16(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_i16(uint64_t handle) { (void)handle; }
EXPORT int16_t ffi_syncbase_ffi_rust_future_complete_i16(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_u32(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_u32(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_u32(uint64_t handle) { (void)handle; }
EXPORT uint32_t ffi_syncbase_ffi_rust_future_complete_u32(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_i32(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_i32(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_i32(uint64_t handle) { (void)handle; }
EXPORT int32_t ffi_syncbase_ffi_rust_future_complete_i32(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_u64(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_u64(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_u64(uint64_t handle) { (void)handle; }
EXPORT uint64_t ffi_syncbase_ffi_rust_future_complete_u64(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_i64(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_i64(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_i64(uint64_t handle) { (void)handle; }
EXPORT int64_t ffi_syncbase_ffi_rust_future_complete_i64(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_f32(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_f32(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_f32(uint64_t handle) { (void)handle; }
EXPORT float ffi_syncbase_ffi_rust_future_complete_f32(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_f64(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_f64(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_f64(uint64_t handle) { (void)handle; }
EXPORT double ffi_syncbase_ffi_rust_future_complete_f64(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_pointer(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_pointer(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_pointer(uint64_t handle) { (void)handle; }
EXPORT void* ffi_syncbase_ffi_rust_future_complete_pointer(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return 0; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_rust_buffer(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_rust_buffer(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_rust_buffer(uint64_t handle) { (void)handle; }
EXPORT RustBuffer ffi_syncbase_ffi_rust_future_complete_rust_buffer(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; return (RustBuffer){0}; }
EXPORT void ffi_syncbase_ffi_rust_future_poll_void(uint64_t handle, void * callback, uint64_t data) { (void)handle; (void)callback; (void)data; }
EXPORT void ffi_syncbase_ffi_rust_future_cancel_void(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_free_void(uint64_t handle) { (void)handle; }
EXPORT void ffi_syncbase_ffi_rust_future_complete_void(uint64_t handle, RustCallStatus *status) { (void)handle, (void)status; }
