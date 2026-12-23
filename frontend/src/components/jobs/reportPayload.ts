export const SUPPORTED_REPORT_FORMATS = ['PDF', 'JSON', 'CSV'] as const;
export type SupportedReportFormat = (typeof SUPPORTED_REPORT_FORMATS)[number];
export const DEFAULT_REPORT_FORMAT: SupportedReportFormat = 'PDF';

export const REPORT_SECTION_TYPES = ['TEXT', 'TABLE', 'METRICS'] as const;
export type ReportSectionType = (typeof REPORT_SECTION_TYPES)[number];

export const REPORT_MAX_SECTIONS = 50;
export const REPORT_MAX_REPORT_TYPE_LENGTH = 120;
export const REPORT_MAX_TITLE_LENGTH = 200;
export const REPORT_MAX_COMPANY_LENGTH = 120;
export const REPORT_MAX_CONFIDENTIALITY_LENGTH = 64;
export const REPORT_MAX_STATUS_LENGTH = 64;
export const REPORT_MAX_SECTION_NAME_LENGTH = 150;
export const REPORT_MAX_TEXT_LENGTH = 20_000;
export const REPORT_MAX_TABLE_COLUMNS = 12;
export const REPORT_MAX_TABLE_ROWS = 500;
export const REPORT_MAX_COLUMN_NAME_LENGTH = 100;
export const REPORT_MAX_CELL_LENGTH = 2_000;
export const REPORT_MAX_METRICS = 30;
export const REPORT_MAX_METRIC_LABEL_LENGTH = 100;
export const REPORT_MAX_METRIC_VALUE_LENGTH = 100;
export const REPORT_MAX_METRIC_UNIT_LENGTH = 32;
export const REPORT_MAX_METRIC_STATUS_LENGTH = 48;
export const REPORT_MAX_METADATA_ENTRIES = 20;

export interface ReportMetricInput {
  label: string;
  value: string | number | boolean;
  unit?: string;
  status?: string;
}

export interface TextReportSectionInput {
  name: string;
  type: 'TEXT';
  content?: string;
  paragraphs?: string[];
}

export interface TableReportSectionInput {
  name: string;
  type: 'TABLE';
  columns: string[];
  rows: (string | number | boolean | null)[][];
  content?: string;
}

export interface MetricsReportSectionInput {
  name: string;
  type: 'METRICS';
  metrics: ReportMetricInput[];
  content?: string;
}

export type StructuredReportSectionInput =
  | TextReportSectionInput
  | TableReportSectionInput
  | MetricsReportSectionInput;

export const DEFAULT_STRUCTURED_SECTIONS: StructuredReportSectionInput[] = [
  {
    name: 'Executive Summary',
    type: 'TEXT',
    content: 'Summary information supplied by the report producer.',
  },
  {
    name: 'Reconciliation Details',
    type: 'TABLE',
    columns: ['Category', 'Status', 'Description'],
    rows: [
      ['Summary', 'Generated', 'Primary ledger reconciliation'],
      ['Exceptions', 'Generated', 'Variance and exception review'],
      ['Settlement', 'Generated', 'Settlement batch confirmation'],
    ],
  },
  {
    name: 'Observations',
    type: 'TEXT',
    content: 'Observations supplied by the report producer.',
  },
];

export const REPORT_GENERATION_DEFAULT_PAYLOAD: Record<string, unknown> = {
  reportType: 'daily-reconciliation',
  format: DEFAULT_REPORT_FORMAT,
  title: 'Daily Reconciliation Report',
  sections: DEFAULT_STRUCTURED_SECTIONS,
};

export const REPORT_FORMAT_HELPER_TEXT =
  'Supported formats: PDF (corporate layout), JSON, and CSV (UTF-8 downloadable artifacts).';

export function parseSupportedReportFormat(value: unknown): SupportedReportFormat | null {
  if (typeof value !== 'string') {
    return null;
  }
  const normalized = value.trim().toUpperCase();
  if (normalized === 'PDF' || normalized === 'JSON' || normalized === 'CSV') {
    return normalized;
  }
  return null;
}

export function withReportFormat(
  payload: Record<string, unknown>,
  format: SupportedReportFormat,
): Record<string, unknown> {
  return {
    ...payload,
    format,
  };
}

export function withReportTitle(
  payload: Record<string, unknown>,
  title: string,
): Record<string, unknown> {
  if (!title.trim()) {
    const next = { ...payload };
    delete next.title;
    return next;
  }
  return {
    ...payload,
    title,
  };
}

export function tryParseJsonObject(raw: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return null;
    }
    return parsed as Record<string, unknown>;
  } catch {
    return null;
  }
}

export function extractStructuredSections(
  sections: unknown,
): StructuredReportSectionInput[] | null {
  if (!Array.isArray(sections) || sections.length === 0) {
    return null;
  }
  const result: StructuredReportSectionInput[] = [];
  for (const item of sections) {
    if (typeof item !== 'object' || item === null || Array.isArray(item)) {
      return null;
    }
    const obj = item as Record<string, unknown>;
    if (typeof obj.type !== 'string' || !obj.type.trim()) {
      return null;
    }
    const name = typeof obj.name === 'string' ? obj.name : '';
    const rawType = obj.type.trim().toUpperCase();
    if (rawType === 'TABLE') {
      const columns = Array.isArray(obj.columns)
        ? obj.columns.map((c) => (typeof c === 'string' ? c : String(c ?? '')))
        : ['Item', 'Status', 'Notes'];
      const rows = Array.isArray(obj.rows)
        ? obj.rows.map((r) =>
            Array.isArray(r) ? r.map((cell) => (cell == null ? '' : String(cell))) : [String(r ?? '')],
          )
        : [];
      const content = typeof obj.content === 'string' ? obj.content : undefined;
      result.push({ name, type: 'TABLE', columns, rows, ...(content !== undefined ? { content } : {}) });
    } else if (rawType === 'METRICS') {
      const metrics: ReportMetricInput[] = Array.isArray(obj.metrics)
        ? obj.metrics
            .filter((m): m is Record<string, unknown> => typeof m === 'object' && m !== null && !Array.isArray(m))
            .map((m) => ({
              label: typeof m.label === 'string' ? m.label : '',
              value:
                typeof m.value === 'string' || typeof m.value === 'number' || typeof m.value === 'boolean'
                  ? m.value
                  : '',
              ...(typeof m.unit === 'string' && m.unit.trim() ? { unit: m.unit.trim() } : {}),
              ...(typeof m.status === 'string' && m.status.trim() ? { status: m.status.trim() } : {}),
            }))
        : [];
      const content = typeof obj.content === 'string' ? obj.content : undefined;
      result.push({ name, type: 'METRICS', metrics, ...(content !== undefined ? { content } : {}) });
    } else if (rawType === 'TEXT') {
      if (Array.isArray(obj.paragraphs)) {
        const paragraphs = obj.paragraphs.map((p) => (typeof p === 'string' ? p : String(p ?? '')));
        result.push({ name, type: 'TEXT', paragraphs });
      } else {
        const content = typeof obj.content === 'string' ? obj.content : '';
        result.push({ name, type: 'TEXT', content });
      }
    } else {
      return null;
    }
  }
  return result;
}

function isScalarValue(value: unknown): value is string | number | boolean {
  if (typeof value === 'string' || typeof value === 'boolean') {
    return true;
  }
  return typeof value === 'number' && Number.isFinite(value);
}

function validateCleanString(
  raw: unknown,
  fieldName: string,
  maxLength: number,
): string | null {
  if (typeof raw !== 'string' || !raw.trim()) {
    return `Payload field "${fieldName}" must be a non-blank string`;
  }
  if (raw.includes('\0')) {
    return `Payload field "${fieldName}" must not contain null bytes`;
  }
  const normalized = raw.replace(/\r\n?/g, '\n').trim();
  if (normalized.length > maxLength) {
    return `Payload field "${fieldName}" must not exceed ${maxLength} characters`;
  }
  return null;
}

function validateStructuredSection(section: Record<string, unknown>, index: number): string | null {
  const prefix = `sections[${index}]`;
  const nameError = validateCleanString(section.name, `${prefix}.name`, REPORT_MAX_SECTION_NAME_LENGTH);
  if (nameError) {
    return nameError;
  }
  if (section.type === undefined || section.type === null) {
    return `Payload field "${prefix}.type" is required (TEXT, TABLE, or METRICS)`;
  }
  if (typeof section.type !== 'string' || !section.type.trim()) {
    return `Payload field "${prefix}.type" must be a non-blank string`;
  }
  const type = section.type.trim().toUpperCase();
  if (type === 'TEXT') {
    const hasContent = section.content !== undefined && section.content !== null;
    const hasParagraphs = section.paragraphs !== undefined && section.paragraphs !== null;
    if (hasContent && hasParagraphs) {
      return `Section "${prefix}" must specify either "content" or "paragraphs", not both`;
    }
    if (hasParagraphs) {
      if (!Array.isArray(section.paragraphs) || section.paragraphs.length === 0) {
        return `Payload field "${prefix}.paragraphs" must be a non-empty array of strings`;
      }
      for (let p = 0; p < section.paragraphs.length; p++) {
        const pErr = validateCleanString(
          section.paragraphs[p],
          `${prefix}.paragraphs[${p}]`,
          REPORT_MAX_TEXT_LENGTH,
        );
        if (pErr) {
          return pErr;
        }
      }
      return null;
    }
    return validateCleanString(section.content, `${prefix}.content`, REPORT_MAX_TEXT_LENGTH);
  }
  if (type === 'TABLE') {
    if (!Array.isArray(section.columns) || section.columns.length === 0) {
      return `Payload field "${prefix}.columns" must be a non-empty array`;
    }
    if (section.columns.length > REPORT_MAX_TABLE_COLUMNS) {
      return `Payload field "${prefix}.columns" must not exceed ${REPORT_MAX_TABLE_COLUMNS} columns`;
    }
    for (let c = 0; c < section.columns.length; c++) {
      const colErr = validateCleanString(
        section.columns[c],
        `${prefix}.columns[${c}]`,
        REPORT_MAX_COLUMN_NAME_LENGTH,
      );
      if (colErr) {
        return colErr;
      }
    }
    if (!Array.isArray(section.rows)) {
      return `Payload field "${prefix}.rows" must be an array`;
    }
    if (section.rows.length > REPORT_MAX_TABLE_ROWS) {
      return `Payload field "${prefix}.rows" must not exceed ${REPORT_MAX_TABLE_ROWS} rows`;
    }
    for (let r = 0; r < section.rows.length; r++) {
      const row = section.rows[r];
      if (!Array.isArray(row)) {
        return `Payload field "${prefix}.rows[${r}]" must be an array of cells`;
      }
      if (row.length !== section.columns.length) {
        return `Table row "${prefix}.rows[${r}]" has ${row.length} cells, expected ${section.columns.length} matching columns`;
      }
      for (let c = 0; c < row.length; c++) {
        const cell = row[c];
        if (cell === null || cell === undefined) {
          continue;
        }
        if (!isScalarValue(cell)) {
          return `Payload field "${prefix}.rows[${r}][${c}]" must be a scalar value (string, number, boolean, or null)`;
        }
        const cellStr = String(cell);
        if (cellStr.includes('\0')) {
          return `Payload field "${prefix}.rows[${r}][${c}]" must not contain null bytes`;
        }
        if (cellStr.replace(/\r\n?/g, '\n').length > REPORT_MAX_CELL_LENGTH) {
          return `Payload field "${prefix}.rows[${r}][${c}]" exceeds maximum length of ${REPORT_MAX_CELL_LENGTH}`;
        }
      }
    }
    if (section.content !== undefined && section.content !== null) {
      return validateCleanString(section.content, `${prefix}.content`, REPORT_MAX_TEXT_LENGTH);
    }
    return null;
  }
  if (type === 'METRICS') {
    if (!Array.isArray(section.metrics) || section.metrics.length === 0) {
      return `Payload field "${prefix}.metrics" must be a non-empty array`;
    }
    if (section.metrics.length > REPORT_MAX_METRICS) {
      return `Payload field "${prefix}.metrics" must not exceed ${REPORT_MAX_METRICS} items`;
    }
    for (let m = 0; m < section.metrics.length; m++) {
      const item = section.metrics[m];
      if (typeof item !== 'object' || item === null || Array.isArray(item)) {
        return `Payload field "${prefix}.metrics[${m}]" must be an object`;
      }
      const metric = item as Record<string, unknown>;
      const mPrefix = `${prefix}.metrics[${m}]`;
      const labelErr = validateCleanString(metric.label, `${mPrefix}.label`, REPORT_MAX_METRIC_LABEL_LENGTH);
      if (labelErr) {
        return labelErr;
      }
      if (metric.value === undefined || metric.value === null) {
        return `Payload field "${mPrefix}.value" is required`;
      }
      if (!isScalarValue(metric.value)) {
        return `Payload field "${mPrefix}.value" must be a scalar value (string, number, or boolean)`;
      }
      const valueStr = String(metric.value);
      if (valueStr.includes('\0')) {
        return `Payload field "${mPrefix}.value" must not contain null bytes`;
      }
      if (!valueStr.trim()) {
        return `Payload field "${mPrefix}.value" must not be blank`;
      }
      if (valueStr.replace(/\r\n?/g, '\n').length > REPORT_MAX_METRIC_VALUE_LENGTH) {
        return `Payload field "${mPrefix}.value" exceeds maximum length of ${REPORT_MAX_METRIC_VALUE_LENGTH}`;
      }
      if (metric.detail !== undefined) {
        return `Payload field "${mPrefix}.detail" is unsupported; use "unit" and "status"`;
      }
      if (metric.unit !== undefined && metric.unit !== null) {
        const unitErr = validateCleanString(metric.unit, `${mPrefix}.unit`, REPORT_MAX_METRIC_UNIT_LENGTH);
        if (unitErr) {
          return unitErr;
        }
      }
      if (metric.status !== undefined && metric.status !== null) {
        const statusErr = validateCleanString(metric.status, `${mPrefix}.status`, REPORT_MAX_METRIC_STATUS_LENGTH);
        if (statusErr) {
          return statusErr;
        }
      }
    }
    if (section.content !== undefined && section.content !== null) {
      return validateCleanString(section.content, `${prefix}.content`, REPORT_MAX_TEXT_LENGTH);
    }
    return null;
  }
  return `Unsupported section type "${section.type}" at "${prefix}.type". Supported types are TEXT, TABLE, and METRICS.`;
}

export function validateReportGenerationPayload(payload: Record<string, unknown>): string | null {
  const { reportType, format, title, companyName, confidentiality, status, executiveSummary, metadata, sections } =
    payload;

  const reportTypeErr = validateCleanString(reportType, 'reportType', REPORT_MAX_REPORT_TYPE_LENGTH);
  if (reportTypeErr) {
    return reportTypeErr;
  }

  if (title !== undefined && title !== null) {
    const titleErr = validateCleanString(title, 'title', REPORT_MAX_TITLE_LENGTH);
    if (titleErr) {
      return titleErr;
    }
  }

  if (companyName !== undefined && companyName !== null) {
    const companyErr = validateCleanString(companyName, 'companyName', REPORT_MAX_COMPANY_LENGTH);
    if (companyErr) {
      return companyErr;
    }
  }

  if (confidentiality !== undefined && confidentiality !== null) {
    const confErr = validateCleanString(confidentiality, 'confidentiality', REPORT_MAX_CONFIDENTIALITY_LENGTH);
    if (confErr) {
      return confErr;
    }
  }

  if (status !== undefined && status !== null) {
    const statusErr = validateCleanString(status, 'status', REPORT_MAX_STATUS_LENGTH);
    if (statusErr) {
      return statusErr;
    }
  }

  if (executiveSummary !== undefined && executiveSummary !== null) {
    const summaryErr = validateCleanString(executiveSummary, 'executiveSummary', REPORT_MAX_TEXT_LENGTH);
    if (summaryErr) {
      return summaryErr;
    }
  }

  if (metadata !== undefined && metadata !== null) {
    if (typeof metadata !== 'object' || Array.isArray(metadata)) {
      return 'Payload field "metadata" must be a JSON object';
    }
    const entries = Object.entries(metadata as Record<string, unknown>);
    if (entries.length > REPORT_MAX_METADATA_ENTRIES) {
      return `Payload field "metadata" must not exceed ${REPORT_MAX_METADATA_ENTRIES} entries`;
    }
    for (const [k, v] of entries) {
      if (!k.trim() || k.trim().length > 80) {
        return 'Metadata keys must be non-blank strings of at most 80 characters';
      }
      if (v !== null && v !== undefined && (!isScalarValue(v) || String(v).length > 300)) {
        return `Payload field "metadata.${k}" must be a scalar value of at most 300 characters`;
      }
    }
  }

  if (format !== undefined && format !== null) {
    if (typeof format !== 'string' || !format.trim()) {
      return 'Payload field "format" must be PDF, JSON, or CSV';
    }
    const normalized = format.trim().toUpperCase();
    if (normalized !== 'PDF' && normalized !== 'JSON' && normalized !== 'CSV') {
      return `Unsupported report format "${format.trim()}". Supported formats are PDF, JSON, and CSV.`;
    }
  }

  if (sections !== undefined && sections !== null) {
    if (typeof sections === 'number') {
      if (!Number.isInteger(sections) || sections < 1 || sections > REPORT_MAX_SECTIONS) {
        return `Payload field "sections" must be an integer between 1 and ${REPORT_MAX_SECTIONS}`;
      }
    } else if (Array.isArray(sections)) {
      if (sections.length < 1 || sections.length > REPORT_MAX_SECTIONS) {
        return `Payload field "sections" list must have 1 to ${REPORT_MAX_SECTIONS} items`;
      }
      const first = sections[0];
      if (typeof first === 'string') {
        for (let i = 0; i < sections.length; i++) {
          const item = sections[i];
          if (typeof item !== 'string') {
            return 'Payload field "sections" must not mix string names and structured section objects';
          }
          const strErr = validateCleanString(item, `sections[${i}]`, REPORT_MAX_SECTION_NAME_LENGTH);
          if (strErr) {
            return strErr;
          }
        }
      } else if (typeof first === 'object' && first !== null && !Array.isArray(first)) {
        for (let i = 0; i < sections.length; i++) {
          const item = sections[i];
          if (typeof item !== 'object' || item === null || Array.isArray(item)) {
            return `Payload field "sections[${i}]" must be a structured section object`;
          }
          const sectionErr = validateStructuredSection(item as Record<string, unknown>, i);
          if (sectionErr) {
            return sectionErr;
          }
        }
      } else {
        return 'Every item in "sections" must be a non-blank string or a structured section object';
      }
    } else {
      return 'Payload field "sections" must be an integer (1-50), list of names, or structured section definitions';
    }
  }

  return null;
}
