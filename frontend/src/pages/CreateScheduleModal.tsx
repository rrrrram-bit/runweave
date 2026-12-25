import React, { useCallback, useEffect, useId, useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { ApiProblemError } from '../api/client';
import { createSchedule, scheduleKeys } from '../api/schedules';
import type { CreateScheduleRequest, JobPriority, MisfirePolicy } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import { Button, ErrorBanner, FormField, Modal, useToast } from '../components/ui';
import { ReportFormatField } from '../components/jobs/ReportFormatField';
import {
  REPORT_GENERATION_DEFAULT_PAYLOAD,
  type SupportedReportFormat,
  tryParseJsonObject,
  validateReportGenerationPayload,
  withReportFormat,
} from '../components/jobs/reportPayload';

export type ScheduleJobType = 'DATA_SYNC' | 'REPORT_GENERATION';

const PAYLOAD_TEMPLATES: Record<ScheduleJobType, string> = {
  DATA_SYNC: JSON.stringify(
    {
      source: 'orders-db',
      destination: 'analytics-warehouse',
      recordCount: 250,
      batchSize: 100,
    },
    null,
    2,
  ),
  REPORT_GENERATION: JSON.stringify(REPORT_GENERATION_DEFAULT_PAYLOAD, null, 2),
};

function isValidIanaTimezone(tz: string): boolean {
  try {
    Intl.DateTimeFormat(undefined, { timeZone: tz });
    return true;
  } catch {
    return false;
  }
}

function isSixFieldCron(expr: string): boolean {
  const parts = expr.trim().split(/\s+/).filter(Boolean);
  return parts.length === 6;
}

export interface CreateScheduleModalProps {
  open: boolean;
  onClose: () => void;
}

export function CreateScheduleModal({ open, onClose }: CreateScheduleModalProps) {
  const { user } = useAuth();
  const isDemo = user?.role === 'DEMO';
  const defaultRetries = isDemo ? '2' : '3';
  const defaultTimeout = isDemo ? '60000' : '300000';

  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const jobTypeId = useId();
  const priorityId = useId();
  const misfirePolicyId = useId();
  const payloadId = useId();

  const [name, setName] = useState('');
  const [jobType, setJobType] = useState<ScheduleJobType>('DATA_SYNC');
  const [priority, setPriority] = useState<JobPriority>('NORMAL');
  const [cronExpression, setCronExpression] = useState('0 */5 * * * *');
  const [timezone, setTimezone] = useState('UTC');
  const [misfirePolicy, setMisfirePolicy] = useState<MisfirePolicy>('FIRE_ONCE');
  const [maxRetries, setMaxRetries] = useState(defaultRetries);
  const [initialBackoffMs, setInitialBackoffMs] = useState('5000');
  const [backoffMultiplier, setBackoffMultiplier] = useState('2.0');
  const [timeoutMs, setTimeoutMs] = useState(defaultTimeout);
  const [payloadText, setPayloadText] = useState(PAYLOAD_TEMPLATES.DATA_SYNC);
  const [payloadDirty, setPayloadDirty] = useState(false);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [topError, setTopError] = useState<unknown>(null);

  const resetForm = useCallback(() => {
    setName('');
    setJobType('DATA_SYNC');
    setPriority('NORMAL');
    setCronExpression('0 */5 * * * *');
    setTimezone('UTC');
    setMisfirePolicy('FIRE_ONCE');
    setMaxRetries(defaultRetries);
    setInitialBackoffMs('5000');
    setBackoffMultiplier('2.0');
    setTimeoutMs(defaultTimeout);
    setPayloadText(PAYLOAD_TEMPLATES.DATA_SYNC);
    setPayloadDirty(false);
    setFieldErrors({});
    setTopError(null);
  }, [defaultRetries, defaultTimeout]);

  useEffect(() => {
    if (!open) {
      resetForm();
    }
  }, [open, resetForm]);

  const mutation = useMutation({
    mutationFn: (request: CreateScheduleRequest) => createSchedule(request),
    onSuccess: (created) => {
      void queryClient.invalidateQueries({ queryKey: scheduleKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Schedule created',
        description: `${created.name} (${created.cronExpression}) is now active.`,
      });
      resetForm();
      onClose();
    },
    onError: (err) => {
      setTopError(err);
      if (err instanceof ApiProblemError && err.validationErrors) {
        setFieldErrors(err.validationErrors);
      }
    },
  });

  const clearPayloadError = () => {
    setFieldErrors((prev) => {
      if (!prev.payload) {
        return prev;
      }
      const next = { ...prev };
      delete next.payload;
      return next;
    });
  };

  const handleJobTypeChange = (nextType: ScheduleJobType) => {
    setJobType(nextType);
    if (!payloadDirty) {
      setPayloadText(PAYLOAD_TEMPLATES[nextType]);
      clearPayloadError();
    }
  };

  const updateScheduleReportPayload = (nextPayload: Record<string, unknown>) => {
    setPayloadText(JSON.stringify(nextPayload, null, 2));
    setPayloadDirty(true);
    if (!validateReportGenerationPayload(nextPayload)) {
      clearPayloadError();
    }
  };

  const handlePayloadTextChange = (nextText: string) => {
    setPayloadText(nextText);
    setPayloadDirty(true);
    const parsedObj = tryParseJsonObject(nextText);
    if (!parsedObj) {
      return;
    }
    const nextReportErr =
      jobType === 'REPORT_GENERATION' ? validateReportGenerationPayload(parsedObj) : null;
    if (!nextReportErr) {
      clearPayloadError();
    } else {
      setFieldErrors((prev) => (prev.payload ? { ...prev, payload: nextReportErr } : prev));
    }
  };

  const handleReportFormatChange = (nextFormat: SupportedReportFormat) => {
    const parsedObj = tryParseJsonObject(payloadText);
    const nextPayload = withReportFormat(parsedObj ?? REPORT_GENERATION_DEFAULT_PAYLOAD, nextFormat);
    updateScheduleReportPayload(nextPayload);
  };

  const handleClose = () => {
    if (mutation.isPending) {
      return;
    }
    mutation.reset();
    resetForm();
    onClose();
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    setFieldErrors({});
    setTopError(null);

    const errors: Record<string, string> = {};
    const trimmedName = name.trim();
    if (!trimmedName) {
      errors.name = 'Schedule name is required';
    } else if (trimmedName.length > 200) {
      errors.name = 'Schedule name must not exceed 200 characters';
    }

    const trimmedCron = cronExpression.trim();
    if (!trimmedCron) {
      errors.cronExpression = 'Cron expression is required';
    } else if (trimmedCron.length > 100) {
      errors.cronExpression = 'Cron expression must not exceed 100 characters';
    } else if (!isSixFieldCron(trimmedCron)) {
      errors.cronExpression =
        'Cron expression must be a 6-field Spring cron (sec min hour day month weekday)';
    }

    const trimmedTimezone = timezone.trim();
    if (!trimmedTimezone) {
      errors.timezone = 'Timezone is required';
    } else if (trimmedTimezone.length > 64) {
      errors.timezone = 'Timezone must not exceed 64 characters';
    } else if (!isValidIanaTimezone(trimmedTimezone)) {
      errors.timezone = 'Enter a valid IANA timezone (e.g. UTC, America/New_York)';
    }

    const parsedMaxRetries = Number(maxRetries);
    if (!Number.isInteger(parsedMaxRetries) || parsedMaxRetries < 0 || parsedMaxRetries > 20) {
      errors.maxRetries = 'Must be an integer between 0 and 20';
    }

    const parsedBackoff = Number(initialBackoffMs);
    if (!Number.isInteger(parsedBackoff) || parsedBackoff < 100) {
      errors.initialBackoffMs = 'Must be an integer of at least 100 ms';
    }

    const parsedMultiplier = Number(backoffMultiplier);
    if (!Number.isFinite(parsedMultiplier) || parsedMultiplier < 1.0 || parsedMultiplier > 10.0) {
      errors.backoffMultiplier = 'Must be between 1.0 and 10.0';
    }

    const parsedTimeout = Number(timeoutMs);
    if (!Number.isInteger(parsedTimeout) || parsedTimeout < 1000 || parsedTimeout > 3600000) {
      errors.timeoutMs = 'Must be an integer between 1000 and 3600000 ms';
    }

    let parsedPayload: Record<string, unknown> = {};
    try {
      const parsed: unknown = JSON.parse(payloadText);
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        errors.payload = 'Payload must be a JSON object';
      } else {
        parsedPayload = parsed as Record<string, unknown>;
        if (jobType === 'REPORT_GENERATION') {
          const reportError = validateReportGenerationPayload(parsedPayload);
          if (reportError) {
            errors.payload = reportError;
          }
        }
      }
    } catch {
      errors.payload = 'Payload must be valid JSON';
    }

    if (Object.keys(errors).length > 0) {
      setFieldErrors(errors);
      return;
    }

    const requestBody: CreateScheduleRequest = {
      name: trimmedName,
      jobType,
      priority,
      cronExpression: trimmedCron,
      timezone: trimmedTimezone,
      misfirePolicy,
      maxRetries: parsedMaxRetries,
      initialBackoffMs: parsedBackoff,
      backoffMultiplier: parsedMultiplier,
      timeoutMs: parsedTimeout,
      payload: parsedPayload,
    };

    mutation.mutate(requestBody);
  };

  return (
    <Modal
      open={open}
      title="Create Schedule"
      description="Configure a recurring 6-field Spring cron schedule."
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" size="sm" onClick={handleClose} disabled={mutation.isPending}>
            Cancel
          </Button>
          <Button
            type="submit"
            form="create-schedule-form"
            variant="primary"
            size="sm"
            isLoading={mutation.isPending}
          >
            Submit Schedule
          </Button>
        </>
      }
    >
      <form id="create-schedule-form" onSubmit={handleSubmit} className="space-y-3" noValidate>
        {isDemo && (
          <div className="rounded border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-900">
            Demo mode active: max 3 active schedules, minimum interval 60s, timeout ≤ 60s,
            maxRetries ≤ 2, and automatic 1h data cleanup.
          </div>
        )}
        {topError !== null && <ErrorBanner error={topError} />}

        <FormField
          label="Schedule Name"
          name="name"
          required
          maxLength={200}
          placeholder="e.g. nightly-orders-sync"
          value={name}
          onChange={(e) => setName(e.target.value)}
          error={fieldErrors.name}
        />

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
          <div className="space-y-1.5">
            <label htmlFor={jobTypeId} className="block text-xs font-medium text-text-secondary">
              Job Type
            </label>
            <select
              id={jobTypeId}
              value={jobType}
              onChange={(e) => handleJobTypeChange(e.target.value as ScheduleJobType)}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="DATA_SYNC">DATA_SYNC</option>
              <option value="REPORT_GENERATION">REPORT_GENERATION</option>
            </select>
          </div>

          <div className="space-y-1.5">
            <label htmlFor={priorityId} className="block text-xs font-medium text-text-secondary">
              Priority
            </label>
            <select
              id={priorityId}
              value={priority}
              onChange={(e) => setPriority(e.target.value as JobPriority)}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="CRITICAL">CRITICAL</option>
              <option value="HIGH">HIGH</option>
              <option value="NORMAL">NORMAL</option>
              <option value="LOW">LOW</option>
            </select>
          </div>

          <div className="space-y-1.5">
            <label
              htmlFor={misfirePolicyId}
              className="block text-xs font-medium text-text-secondary"
            >
              Misfire Policy
            </label>
            <select
              id={misfirePolicyId}
              value={misfirePolicy}
              onChange={(e) => setMisfirePolicy(e.target.value as MisfirePolicy)}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="FIRE_ONCE">FIRE_ONCE</option>
              <option value="SKIP">SKIP</option>
              <option value="CATCH_UP">CATCH_UP</option>
            </select>
          </div>
        </div>

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <FormField
            label="Cron Expression (6-field Spring)"
            name="cronExpression"
            required
            maxLength={100}
            placeholder="0 */5 * * * *"
            value={cronExpression}
            onChange={(e) => setCronExpression(e.target.value)}
            error={fieldErrors.cronExpression}
            hint="Format: sec min hour day month weekday"
            className="font-mono text-xs"
          />

          <FormField
            label="Timezone (IANA)"
            name="timezone"
            required
            maxLength={64}
            placeholder="UTC"
            value={timezone}
            onChange={(e) => setTimezone(e.target.value)}
            error={fieldErrors.timezone}
            hint="e.g. UTC, America/New_York, Asia/Kolkata"
            className="font-mono text-xs"
          />
        </div>

        <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
          <FormField
            label="Max Retries"
            name="maxRetries"
            type="number"
            min={0}
            max={20}
            value={maxRetries}
            onChange={(e) => setMaxRetries(e.target.value)}
            error={fieldErrors.maxRetries}
          />
          <FormField
            label="Backoff (ms)"
            name="initialBackoffMs"
            type="number"
            min={100}
            value={initialBackoffMs}
            onChange={(e) => setInitialBackoffMs(e.target.value)}
            error={fieldErrors.initialBackoffMs}
          />
          <FormField
            label="Multiplier"
            name="backoffMultiplier"
            type="number"
            step="0.1"
            min="1.0"
            max="10.0"
            value={backoffMultiplier}
            onChange={(e) => setBackoffMultiplier(e.target.value)}
            error={fieldErrors.backoffMultiplier}
          />
          <FormField
            label="Timeout (ms)"
            name="timeoutMs"
            type="number"
            min={1000}
            max={3600000}
            value={timeoutMs}
            onChange={(e) => setTimeoutMs(e.target.value)}
            error={fieldErrors.timeoutMs}
          />
        </div>

        {jobType === 'REPORT_GENERATION' && (
          <ReportFormatField
            formatValue={tryParseJsonObject(payloadText)?.format}
            onChange={handleReportFormatChange}
            payload={tryParseJsonObject(payloadText) ?? undefined}
            onPayloadChange={updateScheduleReportPayload}
            disabled={mutation.isPending}
          />
        )}

        <div className="space-y-1.5">
          <div className="flex items-center justify-between">
            <label htmlFor={payloadId} className="block text-xs font-medium text-text-secondary">
              Payload (JSON Object)
            </label>
            <button
              type="button"
              onClick={() => {
                setPayloadText(PAYLOAD_TEMPLATES[jobType]);
                setPayloadDirty(false);
                clearPayloadError();
              }}
              className="font-mono text-[11px] text-accent-primary hover:underline cursor-pointer"
            >
              Reset template
            </button>
          </div>
          <textarea
            id={payloadId}
            rows={5}
            value={payloadText}
            onChange={(e) => handlePayloadTextChange(e.target.value)}
            aria-invalid={Boolean(fieldErrors.payload)}
            className={`w-full rounded border bg-canvas p-2.5 font-mono text-xs text-text-primary ${
              fieldErrors.payload ? 'border-status-danger' : 'border-border-subtle'
            }`}
          />
          {fieldErrors.payload && (
            <p role="alert" className="text-xs text-status-danger">
              {fieldErrors.payload}
            </p>
          )}
        </div>
      </form>
    </Modal>
  );
}
