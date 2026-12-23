import { useEffect, useId, useRef, useState } from 'react';
import { Plus, Trash2 } from 'lucide-react';
import {
  DEFAULT_STRUCTURED_SECTIONS,
  extractStructuredSections,
  parseSupportedReportFormat,
  REPORT_FORMAT_HELPER_TEXT,
  REPORT_SECTION_TYPES,
  type ReportMetricInput,
  type ReportSectionType,
  type StructuredReportSectionInput,
  SUPPORTED_REPORT_FORMATS,
  type SupportedReportFormat,
  withReportTitle,
} from './reportPayload';

export interface ReportFormatFieldProps {
  formatValue: unknown;
  onChange: (format: SupportedReportFormat) => void;
  payload?: Record<string, unknown>;
  onPayloadChange?: (nextPayload: Record<string, unknown>) => void;
  disabled?: boolean;
}

function serializeTableColumns(columns: string[]): string {
  return columns.join(', ');
}

function parseTableColumns(raw: string): string[] {
  return raw.split(',').map((c) => c.trim());
}

function serializeTableRows(rows: (string | number | boolean | null)[][]): string {
  return rows.map((row) => row.map((cell) => (cell == null ? '' : String(cell))).join(' | ')).join('\n');
}

function parseTableRows(raw: string): string[][] {
  const lines = raw.split('\n').filter((line) => line.trim().length > 0);
  if (lines.length === 0) {
    return [];
  }
  return lines.map((line) => line.split('|').map((cell) => cell.trim()));
}

function serializeMetrics(metrics: ReportMetricInput[]): string {
  return metrics
    .map((m) => {
      const unitPart = m.unit ? ` [${m.unit}]` : '';
      const statusPart = m.status ? ` (${m.status})` : '';
      return `${m.label}: ${String(m.value)}${unitPart}${statusPart}`;
    })
    .join('\n');
}

function parseMetrics(raw: string): ReportMetricInput[] {
  const lines = raw.split('\n').filter((line) => line.trim().length > 0);
  return lines.map((line) => {
    const colonIdx = line.indexOf(':');
    if (colonIdx === -1) {
      return { label: line.trim(), value: '' };
    }
    const label = line.slice(0, colonIdx).trim();
    let rest = line.slice(colonIdx + 1).trim();
    let status: string | undefined;
    const statusMatch = /^(.*?)\s*\(([^)]+)\)\s*$/.exec(rest);
    if (statusMatch) {
      rest = (statusMatch[1] ?? '').trim();
      status = statusMatch[2]?.trim() || undefined;
    }
    let unit: string | undefined;
    const unitMatch = /^(.*?)\s*\[([^\]]+)\]\s*$/.exec(rest);
    if (unitMatch) {
      rest = (unitMatch[1] ?? '').trim();
      unit = unitMatch[2]?.trim() || undefined;
    }
    return {
      label,
      value: rest,
      ...(unit ? { unit } : {}),
      ...(status ? { status } : {}),
    };
  });
}

function TableColumnsInput({
  columns,
  ariaLabel,
  disabled,
  onCommit,
}: {
  columns: string[];
  ariaLabel: string;
  disabled: boolean;
  onCommit: (nextColumns: string[]) => void;
}) {
  const [draft, setDraft] = useState(() => serializeTableColumns(columns));
  const lastCommittedKeyRef = useRef<string>(JSON.stringify(columns));

  useEffect(() => {
    const externalKey = JSON.stringify(columns);
    if (externalKey !== lastCommittedKeyRef.current) {
      lastCommittedKeyRef.current = externalKey;
      setDraft(serializeTableColumns(columns));
    }
  }, [columns]);

  return (
    <input
      type="text"
      aria-label={ariaLabel}
      disabled={disabled}
      placeholder="Columns separated by commas (e.g. Category, Status, Description)"
      value={draft}
      onChange={(e) => {
        const raw = e.target.value;
        setDraft(raw);
        const parsed = parseTableColumns(raw);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        onCommit(parsed);
      }}
      onBlur={() => {
        const parsed = parseTableColumns(draft);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        setDraft(serializeTableColumns(parsed));
        onCommit(parsed);
      }}
      className="h-8 w-full rounded border border-border-subtle bg-canvas px-2 font-mono text-[11px] text-text-primary disabled:opacity-60"
    />
  );
}

function TableRowsTextarea({
  rows,
  ariaLabel,
  disabled,
  onCommit,
}: {
  rows: (string | number | boolean | null)[][];
  ariaLabel: string;
  disabled: boolean;
  onCommit: (nextRows: string[][]) => void;
}) {
  const [draft, setDraft] = useState(() => serializeTableRows(rows));
  const lastCommittedKeyRef = useRef<string>(JSON.stringify(rows));

  useEffect(() => {
    const externalKey = JSON.stringify(rows);
    if (externalKey !== lastCommittedKeyRef.current) {
      lastCommittedKeyRef.current = externalKey;
      setDraft(serializeTableRows(rows));
    }
  }, [rows]);

  return (
    <textarea
      rows={3}
      aria-label={ariaLabel}
      disabled={disabled}
      placeholder="One row per line; separate columns with |"
      value={draft}
      onChange={(e) => {
        const raw = e.target.value;
        setDraft(raw);
        const parsed = parseTableRows(raw);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        onCommit(parsed);
      }}
      onBlur={() => {
        const parsed = parseTableRows(draft);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        setDraft(serializeTableRows(parsed));
        onCommit(parsed);
      }}
      className="w-full rounded border border-border-subtle bg-canvas px-2 py-1.5 font-mono text-[11px] text-text-primary disabled:opacity-60"
    />
  );
}

function MetricsTextarea({
  metrics,
  ariaLabel,
  disabled,
  onCommit,
}: {
  metrics: ReportMetricInput[];
  ariaLabel: string;
  disabled: boolean;
  onCommit: (nextMetrics: ReportMetricInput[]) => void;
}) {
  const [draft, setDraft] = useState(() => serializeMetrics(metrics));
  const lastCommittedKeyRef = useRef<string>(JSON.stringify(metrics));

  useEffect(() => {
    const externalKey = JSON.stringify(metrics);
    if (externalKey !== lastCommittedKeyRef.current) {
      lastCommittedKeyRef.current = externalKey;
      setDraft(serializeMetrics(metrics));
    }
  }, [metrics]);

  return (
    <textarea
      rows={2}
      aria-label={ariaLabel}
      disabled={disabled}
      placeholder="One metric per line (Label: Value [unit] (status))"
      value={draft}
      onChange={(e) => {
        const raw = e.target.value;
        setDraft(raw);
        const parsed = parseMetrics(raw);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        onCommit(parsed);
      }}
      onBlur={() => {
        const parsed = parseMetrics(draft);
        lastCommittedKeyRef.current = JSON.stringify(parsed);
        setDraft(serializeMetrics(parsed));
        onCommit(parsed);
      }}
      className="w-full rounded border border-border-subtle bg-canvas px-2 py-1.5 font-mono text-[11px] text-text-primary disabled:opacity-60"
    />
  );
}

export function ReportFormatField({
  formatValue,
  onChange,
  payload,
  onPayloadChange,
  disabled = false,
}: ReportFormatFieldProps) {
  const selectId = useId();
  const titleId = useId();
  const selectedFormat = parseSupportedReportFormat(formatValue);
  const structuredSections = payload ? extractStructuredSections(payload.sections) : null;

  const updateSections = (nextSections: StructuredReportSectionInput[]) => {
    if (!payload || !onPayloadChange) {
      return;
    }
    onPayloadChange({
      ...payload,
      sections: nextSections,
    });
  };

  const handleSectionTypeChange = (idx: number, nextType: ReportSectionType) => {
    if (!structuredSections) {
      return;
    }
    const current = structuredSections[idx];
    if (!current || current.type === nextType) {
      return;
    }
    const nextSections = [...structuredSections];
    if (nextType === 'TABLE') {
      nextSections[idx] = {
        name: current.name || `Section ${idx + 1}`,
        type: 'TABLE',
        columns: ['Item', 'Status', 'Notes'],
        rows: [['Entry 1', 'Generated', 'Details supplied by producer']],
      };
    } else if (nextType === 'METRICS') {
      nextSections[idx] = {
        name: current.name || `Section ${idx + 1}`,
        type: 'METRICS',
        metrics: [
          { label: 'Records Processed', value: '100', unit: 'rows', status: 'Verified' },
          { label: 'Exceptions', value: '0', status: 'Within threshold' },
        ],
      };
    } else {
      nextSections[idx] = {
        name: current.name || `Section ${idx + 1}`,
        type: 'TEXT',
        content: 'Summary information supplied by the report producer.',
      };
    }
    updateSections(nextSections);
  };

  return (
    <div className="space-y-3 rounded-md border border-border-subtle bg-canvas/60 p-3">
      <div className="space-y-1.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <label htmlFor={selectId} className="block text-xs font-medium text-text-secondary">
            Report Format
          </label>
          <span className="font-mono text-[11px] text-text-muted">PDF · JSON · CSV</span>
        </div>
        <select
          id={selectId}
          value={selectedFormat ?? ''}
          disabled={disabled}
          onChange={(e) => onChange(e.target.value as SupportedReportFormat)}
          className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary disabled:opacity-60"
        >
          {selectedFormat === null && (
            <option value="" disabled>
              Select PDF, JSON, or CSV
            </option>
          )}
          {SUPPORTED_REPORT_FORMATS.map((fmt) => (
            <option key={fmt} value={fmt}>
              {fmt}
            </option>
          ))}
        </select>
        <p className="text-[11px] text-text-muted">{REPORT_FORMAT_HELPER_TEXT}</p>
      </div>

      {payload && onPayloadChange && (
        <>
          <div className="space-y-1.5 border-t border-border-subtle pt-2.5">
            <label htmlFor={titleId} className="block text-xs font-medium text-text-secondary">
              Report Title
            </label>
            <input
              id={titleId}
              type="text"
              maxLength={200}
              disabled={disabled}
              placeholder="e.g. Daily Reconciliation Report"
              value={typeof payload.title === 'string' ? payload.title : ''}
              onChange={(e) => onPayloadChange(withReportTitle(payload, e.target.value))}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 text-xs text-text-primary disabled:opacity-60"
            />
          </div>

          <div className="space-y-2 border-t border-border-subtle pt-2.5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-xs font-medium text-text-secondary">Report Sections</span>
              {structuredSections ? (
                <button
                  type="button"
                  disabled={disabled || structuredSections.length >= 50}
                  onClick={() =>
                    updateSections([
                      ...structuredSections,
                      {
                        name: `Section ${structuredSections.length + 1}`,
                        type: 'TEXT',
                        content: 'Additional details supplied by the report producer.',
                      },
                    ])
                  }
                  className="inline-flex items-center gap-1 font-mono text-[11px] text-accent-primary hover:underline disabled:opacity-50 cursor-pointer"
                >
                  <Plus className="h-3 w-3" aria-hidden="true" />
                  Add section
                </button>
              ) : (
                <button
                  type="button"
                  disabled={disabled}
                  onClick={() => updateSections(DEFAULT_STRUCTURED_SECTIONS)}
                  className="font-mono text-[11px] text-accent-primary hover:underline disabled:opacity-50 cursor-pointer"
                >
                  Use structured sections
                </button>
              )}
            </div>

            {structuredSections ? (
              <div className="space-y-2">
                {structuredSections.map((section, idx) => (
                  <div
                    key={idx}
                    className="space-y-2 rounded border border-border-subtle bg-surface p-2.5"
                  >
                    <div className="flex flex-wrap items-center gap-2">
                      <input
                        type="text"
                        aria-label={`Section ${idx + 1} Name`}
                        disabled={disabled}
                        placeholder="Section heading"
                        value={section.name}
                        onChange={(e) => {
                          const next = [...structuredSections];
                          next[idx] = { ...section, name: e.target.value };
                          updateSections(next);
                        }}
                        className="h-8 min-w-[140px] flex-1 rounded border border-border-subtle bg-canvas px-2 text-xs text-text-primary disabled:opacity-60"
                      />
                      <select
                        aria-label={`Section ${idx + 1} Type`}
                        disabled={disabled}
                        value={section.type}
                        onChange={(e) =>
                          handleSectionTypeChange(idx, e.target.value as ReportSectionType)
                        }
                        className="h-8 rounded border border-border-subtle bg-canvas px-2 font-mono text-[11px] text-text-primary disabled:opacity-60"
                      >
                        {REPORT_SECTION_TYPES.map((sectionType) => (
                          <option key={sectionType} value={sectionType}>
                            {sectionType}
                          </option>
                        ))}
                      </select>
                      {structuredSections.length > 1 && (
                        <button
                          type="button"
                          aria-label={`Remove section ${idx + 1}`}
                          disabled={disabled}
                          onClick={() => {
                            const next = structuredSections.filter((_, i) => i !== idx);
                            updateSections(next);
                          }}
                          className="rounded p-1 text-text-muted hover:bg-hover hover:text-status-danger disabled:opacity-50 cursor-pointer"
                        >
                          <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                        </button>
                      )}
                    </div>

                    {section.type === 'TEXT' && (
                      <textarea
                        rows={2}
                        aria-label={`Section ${idx + 1} Content`}
                        disabled={disabled}
                        placeholder="Narrative text for this section"
                        value={
                          section.content !== undefined
                            ? section.content
                            : (section.paragraphs ?? []).join('\n\n')
                        }
                        onChange={(e) => {
                          const next = [...structuredSections];
                          next[idx] = { name: section.name, type: 'TEXT', content: e.target.value };
                          updateSections(next);
                        }}
                        className="w-full rounded border border-border-subtle bg-canvas px-2 py-1.5 text-xs text-text-primary disabled:opacity-60"
                      />
                    )}

                    {section.type === 'TABLE' && (
                      <div className="space-y-1.5">
                        <TableColumnsInput
                          columns={section.columns}
                          ariaLabel={`Section ${idx + 1} Columns`}
                          disabled={disabled}
                          onCommit={(cols) => {
                            const next = [...structuredSections];
                            next[idx] = { ...section, columns: cols };
                            updateSections(next);
                          }}
                        />
                        <TableRowsTextarea
                          rows={section.rows}
                          ariaLabel={`Section ${idx + 1} Rows`}
                          disabled={disabled}
                          onCommit={(rows) => {
                            const next = [...structuredSections];
                            next[idx] = { ...section, rows };
                            updateSections(next);
                          }}
                        />
                      </div>
                    )}

                    {section.type === 'METRICS' && (
                      <MetricsTextarea
                        metrics={section.metrics}
                        ariaLabel={`Section ${idx + 1} Metrics`}
                        disabled={disabled}
                        onCommit={(metrics) => {
                          const next = [...structuredSections];
                          next[idx] = { ...section, metrics };
                          updateSections(next);
                        }}
                      />
                    )}
                  </div>
                ))}
              </div>
            ) : (
              <p className="text-[11px] text-text-muted">
                Using compact section payload. Edit below or switch to structured sections for
                tables, metrics, and headings.
              </p>
            )}
          </div>
        </>
      )}
    </div>
  );
}
