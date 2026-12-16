import { useEffect, useId, useMemo, useRef, useState } from 'react';
import { ChevronDown, ChevronRight, Plus, Trash2 } from 'lucide-react';
import { Button } from './Button';
import {
  addItemToArrayById,
  addPropertyToObjectById,
  convertNodeType,
  createPayloadNodeId,
  entriesToObject,
  type JsonArrayItem,
  type JsonNodeValue,
  type JsonObjectEntry,
  type JsonValueType,
  objectToEntries,
  removeNodeById,
  updateEntryKeyById,
  updateNodeById,
  validateEntries,
} from './jsonPayloadUtils';

export interface JsonPayloadEditorProps {
  /** Current payload object (used initially and whenever `syncKey` changes). */
  value: Record<string, unknown>;
  /** Change this key when the parent intentionally replaces the payload (e.g. template switch or reset). */
  syncKey?: string | number;
  /** Called on every user edit with the latest valid JS object and any validation error. */
  onChange: (nextValue: Record<string, unknown>, validationError: string | null) => void;
  /** Label displayed above the payload table. */
  label?: string;
  /** External/form-level error message (e.g. from submit validation or backend errors). */
  error?: string;
  /** Optional callback to render a "Reset template" action in the header. */
  onResetTemplate?: () => void;
  /** When true, surfaces inline validation errors even for untouched rows. */
  showValidationErrors?: boolean;
  /** Disables all editing controls while a submission is in flight. */
  disabled?: boolean;
  /** Optional id for the outer container. */
  id?: string;
}

type FlatRow =
  | {
      kind: 'entry';
      entry: JsonObjectEntry;
      depth: number;
      rowNumber: number;
    }
  | {
      kind: 'array-item';
      item: JsonArrayItem;
      index: number;
      depth: number;
      parentLabel: string;
      rowNumber: number;
    }
  | {
      kind: 'add-child';
      containerId: string;
      containerKind: 'object' | 'array';
      containerLabel: string;
      depth: number;
    };

const TYPE_OPTIONS: { value: JsonValueType; label: string }[] = [
  { value: 'string', label: 'String' },
  { value: 'number', label: 'Number' },
  { value: 'boolean', label: 'Boolean' },
  { value: 'object', label: 'Object' },
  { value: 'array', label: 'Array' },
  { value: 'null', label: 'Null' },
];

export function JsonPayloadEditor({
  value,
  syncKey,
  onChange,
  label = 'Payload (JSON Object)',
  error,
  onResetTemplate,
  showValidationErrors = false,
  disabled = false,
  id,
}: JsonPayloadEditorProps) {
  const generatedId = useId();
  const editorId = id ?? generatedId;
  const labelId = `${editorId}-label`;

  const [entries, setEntries] = useState<JsonObjectEntry[]>(() => objectToEntries(value));
  const [collapsedIds, setCollapsedIds] = useState<Set<string>>(() => new Set());
  const [touchedFields, setTouchedFields] = useState<Set<string>>(() => new Set());

  const prevSyncKeyRef = useRef<string | number | undefined>(syncKey);
  const lastValidObjectRef = useRef<Record<string, unknown>>(value);
  const lastValidJsonRef = useRef<string>(JSON.stringify(value));
  const pendingFocusRef = useRef<{ id: string; target: 'key' | 'value' } | null>(null);
  const inputRefs = useRef<Map<string, HTMLInputElement>>(new Map());

  useEffect(() => {
    if (syncKey !== prevSyncKeyRef.current) {
      prevSyncKeyRef.current = syncKey;
      const nextEntries = objectToEntries(value);
      setEntries(nextEntries);
      setCollapsedIds(new Set());
      setTouchedFields(new Set());
      lastValidObjectRef.current = value;
      lastValidJsonRef.current = JSON.stringify(value);
    }
  }, [syncKey, value]);

  useEffect(() => {
    const pending = pendingFocusRef.current;
    if (!pending) {
      return;
    }
    const targetInput = inputRefs.current.get(`${pending.id}:${pending.target}`);
    if (targetInput) {
      targetInput.focus();
      pendingFocusRef.current = null;
    }
  }, [entries]);

  const validation = useMemo(() => validateEntries(entries), [entries]);

  const commitEntries = (nextEntries: JsonObjectEntry[]) => {
    const nextValidation = validateEntries(nextEntries);
    setEntries(nextEntries);

    if (nextValidation.isValid) {
      const nextObject = entriesToObject(nextEntries);
      // Maintain a serialized valid JSON representation internally.
      lastValidJsonRef.current = JSON.stringify(nextObject);
      lastValidObjectRef.current = nextObject;
      onChange(nextObject, null);
    } else {
      onChange(lastValidObjectRef.current, nextValidation.firstError);
    }
  };

  const markTouched = (nodeId: string, field: 'key' | 'value') => {
    const token = `${nodeId}:${field}`;
    setTouchedFields((prev) => {
      if (prev.has(token)) {
        return prev;
      }
      const next = new Set(prev);
      next.add(token);
      return next;
    });
  };

  const toggleCollapsed = (containerId: string) => {
    setCollapsedIds((prev) => {
      const next = new Set(prev);
      if (next.has(containerId)) {
        next.delete(containerId);
      } else {
        next.add(containerId);
      }
      return next;
    });
  };

  const handleAddTopLevelParameter = () => {
    const newEntry: JsonObjectEntry = {
      id: createPayloadNodeId(),
      key: '',
      node: { type: 'string', value: '' },
    };
    pendingFocusRef.current = { id: newEntry.id, target: 'key' };
    commitEntries([...entries, newEntry]);
  };

  const handleAddObjectProperty = (containerId: string) => {
    const newEntry: JsonObjectEntry = {
      id: createPayloadNodeId(),
      key: '',
      node: { type: 'string', value: '' },
    };
    setCollapsedIds((prev) => {
      if (!prev.has(containerId)) {
        return prev;
      }
      const next = new Set(prev);
      next.delete(containerId);
      return next;
    });
    pendingFocusRef.current = { id: newEntry.id, target: 'key' };
    commitEntries(addPropertyToObjectById(entries, containerId, newEntry));
  };

  const handleAddArrayItem = (containerId: string) => {
    const newItem: JsonArrayItem = {
      id: createPayloadNodeId(),
      node: { type: 'string', value: '' },
    };
    setCollapsedIds((prev) => {
      if (!prev.has(containerId)) {
        return prev;
      }
      const next = new Set(prev);
      next.delete(containerId);
      return next;
    });
    pendingFocusRef.current = { id: newItem.id, target: 'value' };
    commitEntries(addItemToArrayById(entries, containerId, newItem));
  };

  const handleDeleteNode = (nodeId: string) => {
    commitEntries(removeNodeById(entries, nodeId));
  };

  const handleKeyChange = (entryId: string, nextKey: string) => {
    markTouched(entryId, 'key');
    commitEntries(updateEntryKeyById(entries, entryId, nextKey));
  };

  const handleTypeChange = (nodeId: string, nextType: JsonValueType) => {
    setCollapsedIds((prev) => {
      if (!prev.has(nodeId)) {
        return prev;
      }
      const next = new Set(prev);
      next.delete(nodeId);
      return next;
    });
    commitEntries(
      updateNodeById(entries, nodeId, (current) => convertNodeType(current, nextType)),
    );
  };

  const handlePrimitiveValueChange = (nodeId: string, nextNode: JsonNodeValue) => {
    markTouched(nodeId, 'value');
    commitEntries(updateNodeById(entries, nodeId, () => nextNode));
  };

  const flatRows = useMemo(() => {
    const rows: FlatRow[] = [];
    let rowCounter = 0;

    const appendContainerChildren = (
      containerId: string,
      node: JsonNodeValue,
      depth: number,
      containerLabel: string,
    ) => {
      if (collapsedIds.has(containerId)) {
        return;
      }
      if (node.type === 'object') {
        for (const child of node.children) {
          rowCounter += 1;
          rows.push({
            kind: 'entry',
            entry: child,
            depth,
            rowNumber: rowCounter,
          });
          if (child.node.type === 'object' || child.node.type === 'array') {
            const childLabel = child.key.trim() || `row ${rowCounter}`;
            appendContainerChildren(child.id, child.node, depth + 1, childLabel);
          }
        }
        rows.push({
          kind: 'add-child',
          containerId,
          containerKind: 'object',
          containerLabel,
          depth,
        });
      } else if (node.type === 'array') {
        node.items.forEach((item, index) => {
          rowCounter += 1;
          rows.push({
            kind: 'array-item',
            item,
            index,
            depth,
            parentLabel: containerLabel,
            rowNumber: rowCounter,
          });
          if (item.node.type === 'object' || item.node.type === 'array') {
            appendContainerChildren(
              item.id,
              item.node,
              depth + 1,
              `${containerLabel}[${index}]`,
            );
          }
        });
        rows.push({
          kind: 'add-child',
          containerId,
          containerKind: 'array',
          containerLabel,
          depth,
        });
      }
    };

    for (const entry of entries) {
      rowCounter += 1;
      rows.push({
        kind: 'entry',
        entry,
        depth: 0,
        rowNumber: rowCounter,
      });
      if (entry.node.type === 'object' || entry.node.type === 'array') {
        const labelForNode = entry.key.trim() || `row ${rowCounter}`;
        appendContainerChildren(entry.id, entry.node, 1, labelForNode);
      }
    }

    return rows;
  }, [entries, collapsedIds]);

  const registerInputRef =
    (nodeId: string, field: 'key' | 'value') => (el: HTMLInputElement | null) => {
      const refKey = `${nodeId}:${field}`;
      if (el) {
        inputRefs.current.set(refKey, el);
      } else {
        inputRefs.current.delete(refKey);
      }
    };

  const renderValueControl = (
    nodeId: string,
    node: JsonNodeValue,
    displayLabel: string,
    valueError: string | undefined,
  ) => {
    switch (node.type) {
      case 'string':
        return (
          <input
            ref={registerInputRef(nodeId, 'value')}
            type="text"
            value={node.value}
            disabled={disabled}
            onChange={(e) =>
              handlePrimitiveValueChange(nodeId, { type: 'string', value: e.target.value })
            }
            onBlur={() => markTouched(nodeId, 'value')}
            placeholder="value"
            aria-label={`Value for ${displayLabel}`}
            className="h-8 w-full min-w-[110px] rounded border border-border-subtle bg-canvas px-2 font-mono text-xs text-text-primary placeholder:text-text-muted transition-colors hover:border-text-muted disabled:opacity-60"
          />
        );
      case 'number':
        return (
          <div className="space-y-1">
            <input
              ref={registerInputRef(nodeId, 'value')}
              type="text"
              inputMode="decimal"
              value={node.value}
              disabled={disabled}
              onChange={(e) =>
                handlePrimitiveValueChange(nodeId, { type: 'number', value: e.target.value })
              }
              onBlur={() => markTouched(nodeId, 'value')}
              placeholder="0"
              aria-label={`Value for ${displayLabel}`}
              aria-invalid={Boolean(valueError)}
              className={`h-8 w-full min-w-[90px] rounded border bg-canvas px-2 font-mono text-xs text-text-primary placeholder:text-text-muted transition-colors tabular-nums disabled:opacity-60 ${
                valueError
                  ? 'border-status-danger focus-visible:outline-status-danger'
                  : 'border-border-subtle hover:border-text-muted'
              }`}
            />
            {valueError && (
              <p role="alert" className="text-[11px] leading-tight text-status-danger">
                {valueError}
              </p>
            )}
          </div>
        );
      case 'boolean':
        return (
          <select
            value={node.value ? 'true' : 'false'}
            disabled={disabled}
            onChange={(e) =>
              handlePrimitiveValueChange(nodeId, {
                type: 'boolean',
                value: e.target.value === 'true',
              })
            }
            aria-label={`Value for ${displayLabel}`}
            className="h-8 w-full min-w-[90px] rounded border border-border-subtle bg-canvas px-2 font-mono text-xs text-text-primary transition-colors hover:border-text-muted disabled:opacity-60"
          >
            <option value="true">true</option>
            <option value="false">false</option>
          </select>
        );
      case 'null':
        return (
          <span
            aria-label={`Value for ${displayLabel}`}
            className="inline-flex h-8 items-center rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs italic text-text-muted"
          >
            null
          </span>
        );
      case 'object':
        return (
          <span className="inline-flex h-8 items-center font-mono text-xs text-text-secondary">
            {`{ ${node.children.length} ${node.children.length === 1 ? 'key' : 'keys'} }`}
          </span>
        );
      case 'array':
        return (
          <span className="inline-flex h-8 items-center font-mono text-xs text-text-secondary">
            {`[ ${node.items.length} ${node.items.length === 1 ? 'item' : 'items'} ]`}
          </span>
        );
    }
  };

  const summaryError = validation.firstError
    ? showValidationErrors || Boolean(error)
      ? `Payload has validation errors: ${validation.firstError}`
      : null
    : (error ?? null);
  const hasVisibleBorderError = Boolean(summaryError);

  return (
    <div id={editorId} className="space-y-1.5" data-valid-json={lastValidJsonRef.current}>
      <div className="flex items-center justify-between gap-2">
        <span id={labelId} className="block text-xs font-medium text-text-secondary">
          {label}
        </span>
        {onResetTemplate && (
          <button
            type="button"
            disabled={disabled}
            onClick={onResetTemplate}
            className="font-mono text-[11px] text-accent-primary hover:underline disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
          >
            Reset template
          </button>
        )}
      </div>

      <div
        role="region"
        aria-labelledby={labelId}
        className={`overflow-hidden rounded-md border bg-surface ${
          hasVisibleBorderError ? 'border-status-danger' : 'border-border-subtle'
        }`}
      >
        <div className="overflow-x-auto">
          <table className="w-full border-collapse text-left text-xs">
            <thead>
              <tr className="border-b border-border-subtle bg-canvas/70 text-[11px] font-medium text-text-secondary">
                <th scope="col" className="min-w-[130px] px-2.5 py-2">
                  Key
                </th>
                <th scope="col" className="min-w-[130px] px-2.5 py-2">
                  Value
                </th>
                <th scope="col" className="w-[104px] px-2.5 py-2">
                  Type
                </th>
                <th scope="col" className="w-[56px] px-2.5 py-2 text-right">
                  Actions
                </th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border-subtle">
              {flatRows.length === 0 ? (
                <tr>
                  <td colSpan={4} className="px-3 py-4 text-center text-xs text-text-muted">
                    No parameters configured. Payload will submit as{' '}
                    <code className="font-mono text-text-secondary">{'{}'}</code>.
                  </td>
                </tr>
              ) : (
                flatRows.map((row) => {
                  if (row.kind === 'add-child') {
                    const indentPx = Math.min(row.depth, 4) * 14 + 10;
                    const actionLabel =
                      row.containerKind === 'object' ? 'Add property' : 'Add item';
                    return (
                      <tr
                        key={`add-${row.containerId}`}
                        className="bg-canvas/40 transition-colors hover:bg-hover/70"
                      >
                        <td colSpan={4} className="py-1.5 pr-2.5" style={{ paddingLeft: indentPx }}>
                          <button
                            type="button"
                            disabled={disabled}
                            onClick={() =>
                              row.containerKind === 'object'
                                ? handleAddObjectProperty(row.containerId)
                                : handleAddArrayItem(row.containerId)
                            }
                            aria-label={`${actionLabel} to ${row.containerLabel}`}
                            className="inline-flex items-center gap-1 rounded border border-dashed border-border-subtle bg-surface px-2 py-1 font-mono text-[11px] font-medium text-accent-primary hover:border-accent-primary/50 hover:bg-canvas disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                          >
                            <Plus className="h-3 w-3" aria-hidden="true" />
                            {actionLabel}
                          </button>
                        </td>
                      </tr>
                    );
                  }

                  const indentPx = Math.min(row.depth, 4) * 14 + 10;

                  if (row.kind === 'entry') {
                    const { entry, rowNumber } = row;
                    const isContainer =
                      entry.node.type === 'object' || entry.node.type === 'array';
                    const isCollapsed = collapsedIds.has(entry.id);
                    const displayLabel = entry.key.trim() || `row ${rowNumber}`;
                    const rawErrors = validation.errorsById[entry.id];
                    const showKeyErr =
                      Boolean(rawErrors?.keyError) &&
                      (showValidationErrors ||
                        touchedFields.has(`${entry.id}:key`) ||
                        Boolean(rawErrors?.keyError?.startsWith('Duplicate')));
                    const showValErr =
                      Boolean(rawErrors?.valueError) &&
                      (showValidationErrors || touchedFields.has(`${entry.id}:value`));
                    const keyError = showKeyErr ? rawErrors?.keyError : undefined;
                    const valueError = showValErr ? rawErrors?.valueError : undefined;

                    return (
                      <tr key={entry.id} className="align-top transition-colors hover:bg-hover/60">
                        <td className="py-2 pr-2" style={{ paddingLeft: indentPx }}>
                          <div className="space-y-1">
                            <div className="flex items-center gap-1">
                              {isContainer && (
                                <button
                                  type="button"
                                  disabled={disabled}
                                  onClick={() => toggleCollapsed(entry.id)}
                                  aria-label={
                                    isCollapsed
                                      ? `Expand ${displayLabel}`
                                      : `Collapse ${displayLabel}`
                                  }
                                  aria-expanded={!isCollapsed}
                                  className="shrink-0 rounded p-0.5 text-text-secondary hover:bg-hover hover:text-text-primary disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                                >
                                  {isCollapsed ? (
                                    <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                                  ) : (
                                    <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                                  )}
                                </button>
                              )}
                              <input
                                ref={registerInputRef(entry.id, 'key')}
                                type="text"
                                value={entry.key}
                                disabled={disabled}
                                onChange={(e) => handleKeyChange(entry.id, e.target.value)}
                                onBlur={() => markTouched(entry.id, 'key')}
                                placeholder="key"
                                aria-label={`Key for row ${rowNumber}`}
                                aria-invalid={Boolean(keyError)}
                                className={`h-8 w-full min-w-[90px] rounded border bg-canvas px-2 font-mono text-xs text-text-primary placeholder:text-text-muted transition-colors disabled:opacity-60 ${
                                  keyError
                                    ? 'border-status-danger focus-visible:outline-status-danger'
                                    : 'border-border-subtle hover:border-text-muted'
                                }`}
                              />
                            </div>
                            {keyError && (
                              <p role="alert" className="text-[11px] leading-tight text-status-danger">
                                {keyError}
                              </p>
                            )}
                          </div>
                        </td>
                        <td className="px-2 py-2">
                          {renderValueControl(entry.id, entry.node, displayLabel, valueError)}
                        </td>
                        <td className="px-2 py-2">
                          <select
                            value={entry.node.type}
                            disabled={disabled}
                            onChange={(e) =>
                              handleTypeChange(entry.id, e.target.value as JsonValueType)
                            }
                            aria-label={`Type for ${displayLabel}`}
                            className="h-8 w-full rounded border border-border-subtle bg-canvas px-1.5 font-mono text-xs text-text-primary transition-colors hover:border-text-muted disabled:opacity-60"
                          >
                            {TYPE_OPTIONS.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))}
                          </select>
                        </td>
                        <td className="py-2 pl-2 pr-2.5 text-right">
                          <button
                            type="button"
                            disabled={disabled}
                            onClick={() => handleDeleteNode(entry.id)}
                            aria-label={`Delete ${displayLabel}`}
                            title={`Delete ${displayLabel}`}
                            className="inline-flex h-8 w-8 items-center justify-center rounded text-text-muted transition-colors hover:bg-status-danger/10 hover:text-status-danger disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                          >
                            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                          </button>
                        </td>
                      </tr>
                    );
                  }

                  // Array item row
                  const { item, index, parentLabel } = row;
                  const isContainer = item.node.type === 'object' || item.node.type === 'array';
                  const isCollapsed = collapsedIds.has(item.id);
                  const displayLabel = `${parentLabel}[${index}]`;
                  const rawErrors = validation.errorsById[item.id];
                  const showValErr =
                    Boolean(rawErrors?.valueError) &&
                    (showValidationErrors || touchedFields.has(`${item.id}:value`));
                  const valueError = showValErr ? rawErrors?.valueError : undefined;

                  return (
                    <tr key={item.id} className="align-top transition-colors hover:bg-hover/60">
                      <td className="py-2 pr-2" style={{ paddingLeft: indentPx }}>
                        <div className="flex items-center gap-1">
                          {isContainer && (
                            <button
                              type="button"
                              disabled={disabled}
                              onClick={() => toggleCollapsed(item.id)}
                              aria-label={
                                isCollapsed ? `Expand ${displayLabel}` : `Collapse ${displayLabel}`
                              }
                              aria-expanded={!isCollapsed}
                              className="shrink-0 rounded p-0.5 text-text-secondary hover:bg-hover hover:text-text-primary disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                            >
                              {isCollapsed ? (
                                <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                              ) : (
                                <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                              )}
                            </button>
                          )}
                          <span className="inline-flex h-8 items-center rounded border border-border-subtle bg-canvas px-2 font-mono text-xs text-text-muted">
                            [{index}]
                          </span>
                        </div>
                      </td>
                      <td className="px-2 py-2">
                        {renderValueControl(item.id, item.node, displayLabel, valueError)}
                      </td>
                      <td className="px-2 py-2">
                        <select
                          value={item.node.type}
                          disabled={disabled}
                          onChange={(e) =>
                            handleTypeChange(item.id, e.target.value as JsonValueType)
                          }
                          aria-label={`Type for ${displayLabel}`}
                          className="h-8 w-full rounded border border-border-subtle bg-canvas px-1.5 font-mono text-xs text-text-primary transition-colors hover:border-text-muted disabled:opacity-60"
                        >
                          {TYPE_OPTIONS.map((opt) => (
                            <option key={opt.value} value={opt.value}>
                              {opt.label}
                            </option>
                          ))}
                        </select>
                      </td>
                      <td className="py-2 pl-2 pr-2.5 text-right">
                        <button
                          type="button"
                          disabled={disabled}
                          onClick={() => handleDeleteNode(item.id)}
                          aria-label={`Delete ${displayLabel}`}
                          title={`Delete ${displayLabel}`}
                          className="inline-flex h-8 w-8 items-center justify-center rounded text-text-muted transition-colors hover:bg-status-danger/10 hover:text-status-danger disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                        >
                          <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                        </button>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border-subtle bg-canvas/70 px-2.5 py-2">
          <Button
            type="button"
            variant="secondary"
            size="sm"
            disabled={disabled}
            onClick={handleAddTopLevelParameter}
          >
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Add Parameter
          </Button>
          <span className="font-mono text-[11px] text-text-muted">
            {entries.length === 0
              ? 'Empty object {}'
              : `${entries.length} ${entries.length === 1 ? 'parameter' : 'parameters'}`}
          </span>
        </div>
      </div>

      {summaryError && (
        <p role="alert" className="text-xs text-status-danger">
          {summaryError}
        </p>
      )}
    </div>
  );
}
