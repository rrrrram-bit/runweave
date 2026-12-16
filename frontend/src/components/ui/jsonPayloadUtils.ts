export type JsonValueType = 'string' | 'number' | 'boolean' | 'object' | 'array' | 'null';

export type JsonNodeValue =
  | { type: 'string'; value: string }
  | { type: 'number'; value: string }
  | { type: 'boolean'; value: boolean }
  | { type: 'null'; value: null }
  | { type: 'object'; children: JsonObjectEntry[] }
  | { type: 'array'; items: JsonArrayItem[] };

export interface JsonObjectEntry {
  id: string;
  key: string;
  node: JsonNodeValue;
}

export interface JsonArrayItem {
  id: string;
  node: JsonNodeValue;
}

export interface NodeValidationError {
  keyError?: string;
  valueError?: string;
}

export interface PayloadValidationResult {
  isValid: boolean;
  errorsById: Record<string, NodeValidationError>;
  firstError: string | null;
}

const JSON_NUMBER_REGEX = /^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/;

let nextNodeCounter = 0;

export function createPayloadNodeId(): string {
  nextNodeCounter += 1;
  return `jp-${nextNodeCounter}`;
}

export function isValidJsonNumber(raw: string): boolean {
  const trimmed = raw.trim();
  if (!JSON_NUMBER_REGEX.test(trimmed)) {
    return false;
  }
  const parsed = Number(trimmed);
  return Number.isFinite(parsed);
}

export function unknownToJsonNode(value: unknown): JsonNodeValue {
  if (value === null || value === undefined) {
    return { type: 'null', value: null };
  }
  if (Array.isArray(value)) {
    return {
      type: 'array',
      items: value.map((item) => ({
        id: createPayloadNodeId(),
        node: unknownToJsonNode(item),
      })),
    };
  }
  if (typeof value === 'object') {
    return {
      type: 'object',
      children: objectToEntries(value as Record<string, unknown>),
    };
  }
  if (typeof value === 'number') {
    return {
      type: 'number',
      value: Number.isFinite(value) ? String(value) : '0',
    };
  }
  if (typeof value === 'boolean') {
    return { type: 'boolean', value };
  }
  return { type: 'string', value: String(value) };
}

export function objectToEntries(obj: Record<string, unknown>): JsonObjectEntry[] {
  return Object.entries(obj).map(([key, val]) => ({
    id: createPayloadNodeId(),
    key,
    node: unknownToJsonNode(val),
  }));
}

export function nodeToUnknown(node: JsonNodeValue): unknown {
  switch (node.type) {
    case 'string':
      return node.value;
    case 'number':
      return Number(node.value.trim());
    case 'boolean':
      return node.value;
    case 'null':
      return null;
    case 'object':
      return entriesToObject(node.children);
    case 'array':
      return node.items.map((item) => nodeToUnknown(item.node));
  }
}

export function entriesToObject(entries: JsonObjectEntry[]): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const entry of entries) {
    // Use Object.defineProperty so prototype-sensitive keys like "__proto__"
    // become ordinary own enumerable data properties instead of mutating [[Prototype]].
    Object.defineProperty(result, entry.key, {
      value: nodeToUnknown(entry.node),
      writable: true,
      enumerable: true,
      configurable: true,
    });
  }
  return result;
}

export function convertNodeType(current: JsonNodeValue, nextType: JsonValueType): JsonNodeValue {
  if (current.type === nextType) {
    return current;
  }
  switch (nextType) {
    case 'string':
      if (current.type === 'number') {
        return { type: 'string', value: current.value };
      }
      if (current.type === 'boolean') {
        return { type: 'string', value: current.value ? 'true' : 'false' };
      }
      return { type: 'string', value: '' };
    case 'number':
      if (current.type === 'string' && isValidJsonNumber(current.value)) {
        return { type: 'number', value: current.value.trim() };
      }
      if (current.type === 'boolean') {
        return { type: 'number', value: current.value ? '1' : '0' };
      }
      return { type: 'number', value: '0' };
    case 'boolean':
      if (current.type === 'string') {
        return { type: 'boolean', value: current.value.trim().toLowerCase() === 'true' };
      }
      if (current.type === 'number') {
        return {
          type: 'boolean',
          value: isValidJsonNumber(current.value) && Number(current.value) !== 0,
        };
      }
      return { type: 'boolean', value: false };
    case 'null':
      return { type: 'null', value: null };
    case 'object':
      return { type: 'object', children: [] };
    case 'array':
      return { type: 'array', items: [] };
  }
}

export function validateEntries(entries: JsonObjectEntry[]): PayloadValidationResult {
  const errorsById: Record<string, NodeValidationError> = {};
  let firstError: string | null = null;

  const recordError = (id: string, field: keyof NodeValidationError, message: string) => {
    errorsById[id] = {
      ...errorsById[id],
      [field]: message,
    };
    if (firstError === null) {
      firstError = message;
    }
  };

  const validateValue = (id: string, node: JsonNodeValue, displayLabel: string) => {
    if (node.type === 'number') {
      if (node.value.trim() === '') {
        recordError(id, 'valueError', `Number value is required for "${displayLabel}"`);
      } else if (!isValidJsonNumber(node.value)) {
        recordError(id, 'valueError', `Invalid number value for "${displayLabel}"`);
      }
    } else if (node.type === 'object') {
      validateObjectList(node.children, displayLabel);
    } else if (node.type === 'array') {
      node.items.forEach((item, index) => {
        validateValue(item.id, item.node, `${displayLabel}[${index}]`);
      });
    }
  };

  const validateObjectList = (list: JsonObjectEntry[], parentPath: string) => {
    const keyCounts = new Map<string, number>();
    for (const entry of list) {
      if (entry.key.trim() !== '') {
        keyCounts.set(entry.key, (keyCounts.get(entry.key) ?? 0) + 1);
      }
    }

    for (const entry of list) {
      const label =
        entry.key.trim() !== ''
          ? parentPath
            ? `${parentPath}.${entry.key}`
            : entry.key
          : parentPath || 'parameter';

      if (entry.key.trim() === '') {
        recordError(entry.id, 'keyError', 'Key cannot be empty');
      } else if ((keyCounts.get(entry.key) ?? 0) > 1) {
        recordError(entry.id, 'keyError', `Duplicate key "${entry.key}"`);
      }

      validateValue(entry.id, entry.node, label);
    }
  };

  validateObjectList(entries, '');

  return {
    isValid: Object.keys(errorsById).length === 0,
    errorsById,
    firstError,
  };
}

function mapNodeChildren(
  node: JsonNodeValue,
  mapEntries: (list: JsonObjectEntry[]) => JsonObjectEntry[],
  mapItems: (list: JsonArrayItem[]) => JsonArrayItem[],
): JsonNodeValue {
  if (node.type === 'object') {
    return { type: 'object', children: mapEntries(node.children) };
  }
  if (node.type === 'array') {
    return { type: 'array', items: mapItems(node.items) };
  }
  return node;
}

export function updateEntryKeyById(
  entries: JsonObjectEntry[],
  targetId: string,
  nextKey: string,
): JsonObjectEntry[] {
  const mapEntries = (list: JsonObjectEntry[]): JsonObjectEntry[] =>
    list.map((entry) => {
      if (entry.id === targetId) {
        return { ...entry, key: nextKey };
      }
      return {
        ...entry,
        node: mapNodeChildren(entry.node, mapEntries, mapItems),
      };
    });

  const mapItems = (list: JsonArrayItem[]): JsonArrayItem[] =>
    list.map((item) => ({
      ...item,
      node: mapNodeChildren(item.node, mapEntries, mapItems),
    }));

  return mapEntries(entries);
}

export function updateNodeById(
  entries: JsonObjectEntry[],
  targetId: string,
  updater: (node: JsonNodeValue) => JsonNodeValue,
): JsonObjectEntry[] {
  const mapEntries = (list: JsonObjectEntry[]): JsonObjectEntry[] =>
    list.map((entry) => {
      if (entry.id === targetId) {
        return { ...entry, node: updater(entry.node) };
      }
      return {
        ...entry,
        node: mapNodeChildren(entry.node, mapEntries, mapItems),
      };
    });

  const mapItems = (list: JsonArrayItem[]): JsonArrayItem[] =>
    list.map((item) => {
      if (item.id === targetId) {
        return { ...item, node: updater(item.node) };
      }
      return {
        ...item,
        node: mapNodeChildren(item.node, mapEntries, mapItems),
      };
    });

  return mapEntries(entries);
}

export function removeNodeById(entries: JsonObjectEntry[], targetId: string): JsonObjectEntry[] {
  const filterEntries = (list: JsonObjectEntry[]): JsonObjectEntry[] =>
    list
      .filter((entry) => entry.id !== targetId)
      .map((entry) => ({
        ...entry,
        node: mapNodeChildren(entry.node, filterEntries, filterItems),
      }));

  const filterItems = (list: JsonArrayItem[]): JsonArrayItem[] =>
    list
      .filter((item) => item.id !== targetId)
      .map((item) => ({
        ...item,
        node: mapNodeChildren(item.node, filterEntries, filterItems),
      }));

  return filterEntries(entries);
}

export function addPropertyToObjectById(
  entries: JsonObjectEntry[],
  containerId: string,
  newEntry: JsonObjectEntry,
): JsonObjectEntry[] {
  return updateNodeById(entries, containerId, (node) => {
    if (node.type !== 'object') {
      return node;
    }
    return {
      type: 'object',
      children: [...node.children, newEntry],
    };
  });
}

export function addItemToArrayById(
  entries: JsonObjectEntry[],
  containerId: string,
  newItem: JsonArrayItem,
): JsonObjectEntry[] {
  return updateNodeById(entries, containerId, (node) => {
    if (node.type !== 'array') {
      return node;
    }
    return {
      type: 'array',
      items: [...node.items, newItem],
    };
  });
}
