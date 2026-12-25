import React, { useCallback, useEffect, useId, useRef, useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { ApiProblemError } from '../../api/client';
import { createJob, jobKeys } from '../../api/jobs';
import type { CreateJobRequest, JobPriority, JobType } from '../../api/types';
import { useAuth } from '../../auth/AuthContext';
import { Button, ErrorBanner, FormField, JsonPayloadEditor, Modal, useToast } from '../ui';
import { ReportFormatField } from './ReportFormatField';
import {
  REPORT_GENERATION_DEFAULT_PAYLOAD,
  type SupportedReportFormat,
  validateReportGenerationPayload,
  withReportFormat,
} from './reportPayload';

const PAYLOAD_TEMPLATES: Record<JobType, Record<string, unknown>> = {
  HTTP_WEBHOOK: {
    url: 'https://example.com/webhooks/runweave',
    method: 'POST',
    body: { event: 'order.created' },
  },
  DATA_SYNC: {
    source: 'orders-db',
    destination: 'analytics-warehouse',
    recordCount: 250,
    batchSize: 100,
  },
  REPORT_GENERATION: REPORT_GENERATION_DEFAULT_PAYLOAD,
};

type CreateScheduleChoice = 'IMMEDIATE' | 'DELAYED';

export interface CreateJobModalProps {
  open: boolean;
  onClose: () => void;
}

export function CreateJobModal({ open, onClose }: CreateJobModalProps) {
  const { user } = useAuth();
  const isDemo = user?.role === 'DEMO';
  const defaultRetries = isDemo ? '2' : '3';
  const defaultTimeout = isDemo ? '60000' : '300000';

  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const jobTypeId = useId();
  const priorityId = useId();
  const scheduleTypeId = useId();
  const payloadId = useId();

  const [name, setName] = useState('');
  const [jobType, setJobType] = useState<JobType>('DATA_SYNC');
  const [priority, setPriority] = useState<JobPriority>('NORMAL');
  const [scheduleType, setScheduleType] = useState<CreateScheduleChoice>('IMMEDIATE');
  const [scheduledAtLocal, setScheduledAtLocal] = useState('');
  const [maxRetries, setMaxRetries] = useState(defaultRetries);
  const [initialBackoffMs, setInitialBackoffMs] = useState('5000');
  const [backoffMultiplier, setBackoffMultiplier] = useState('2.0');
  const [timeoutMs, setTimeoutMs] = useState(defaultTimeout);
  const [payload, setPayload] = useState<Record<string, unknown>>(
    () => PAYLOAD_TEMPLATES.DATA_SYNC,
  );
  const [payloadDirty, setPayloadDirty] = useState(false);
  const [payloadValidationError, setPayloadValidationError] = useState<string | null>(null);
  const [payloadSyncKey, setPayloadSyncKey] = useState(0);
  const [showPayloadValidation, setShowPayloadValidation] = useState(false);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [topError, setTopError] = useState<unknown>(null);

  const idempotencyRef = useRef<{ key: string; fingerprint: string } | null>(null);

  const resetForm = useCallback(() => {
    setName('');
    setJobType('DATA_SYNC');
    setPriority('NORMAL');
    setScheduleType('IMMEDIATE');
    setScheduledAtLocal('');
    setMaxRetries(defaultRetries);
    setInitialBackoffMs('5000');
    setBackoffMultiplier('2.0');
    setTimeoutMs(defaultTimeout);
    setPayload(PAYLOAD_TEMPLATES.DATA_SYNC);
    setPayloadDirty(false);
    setPayloadValidationError(null);
    setPayloadSyncKey((k) => k + 1);
    setShowPayloadValidation(false);
    setFieldErrors({});
    setTopError(null);
    idempotencyRef.current = null;
  }, [defaultRetries, defaultTimeout]);

  useEffect(() => {
    if (!open) {
      resetForm();
    }
  }, [open, resetForm]);

  const mutation = useMutation({
    mutationFn: ({
      request,
      idempotencyKey,
    }: {
      request: CreateJobRequest;
      idempotencyKey: string;
    }) => createJob(request, idempotencyKey),
    onSuccess: (created) => {
      void queryClient.invalidateQueries({ queryKey: jobKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Job created',
        description: `${created.name} (${created.status}) queued for orchestration.`,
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

  const handleJobTypeChange = (nextType: JobType) => {
    setJobType(nextType);
    if (!payloadDirty) {
      setPayload(PAYLOAD_TEMPLATES[nextType]);
      setPayloadValidationError(null);
      setPayloadSyncKey((k) => k + 1);
      setShowPayloadValidation(false);
    }
  };

  const handleResetTemplate = () => {
    setPayload(PAYLOAD_TEMPLATES[jobType]);
    setPayloadDirty(false);
    setPayloadValidationError(null);
    setPayloadSyncKey((k) => k + 1);
    setShowPayloadValidation(false);
    setFieldErrors((prev) => {
      if (!prev.payload) {
        return prev;
      }
      const next = { ...prev };
      delete next.payload;
      return next;
    });
  };

  const updateReportPayload = (nextPayload: Record<string, unknown>) => {
    setPayload(nextPayload);
    setPayloadDirty(true);
    setPayloadValidationError(null);
    setPayloadSyncKey((k) => k + 1);
    if (!validateReportGenerationPayload(nextPayload)) {
      setFieldErrors((prev) => {
        if (!prev.payload) {
          return prev;
        }
        const next = { ...prev };
        delete next.payload;
        return next;
      });
    }
  };

  const handleReportFormatChange = (nextFormat: SupportedReportFormat) => {
    updateReportPayload(withReportFormat(payload, nextFormat));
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
      errors.name = 'Job name is required';
    } else if (trimmedName.length > 200) {
      errors.name = 'Job name must not exceed 200 characters';
    }

    let scheduledAtIso: string | undefined;
    if (scheduleType === 'DELAYED') {
      if (!scheduledAtLocal) {
        errors.scheduledAt = 'Scheduled timestamp is required for DELAYED jobs';
      } else {
        const parsedDate = new Date(scheduledAtLocal);
        if (Number.isNaN(parsedDate.getTime())) {
          errors.scheduledAt = 'Enter a valid date and time';
        } else if (parsedDate.getTime() <= Date.now()) {
          errors.scheduledAt = 'Scheduled time must be strictly in the future';
        } else {
          scheduledAtIso = parsedDate.toISOString();
        }
      }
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

    if (payloadValidationError) {
      errors.payload = payloadValidationError;
      setShowPayloadValidation(true);
    } else if (jobType === 'REPORT_GENERATION') {
      const reportValidationError = validateReportGenerationPayload(payload);
      if (reportValidationError) {
        errors.payload = reportValidationError;
        setShowPayloadValidation(true);
      }
    }

    if (Object.keys(errors).length > 0) {
      setFieldErrors(errors);
      return;
    }

    const requestBody: CreateJobRequest = {
      name: trimmedName,
      jobType,
      priority,
      scheduleType,
      ...(scheduledAtIso ? { scheduledAt: scheduledAtIso } : {}),
      maxRetries: parsedMaxRetries,
      initialBackoffMs: parsedBackoff,
      backoffMultiplier: parsedMultiplier,
      timeoutMs: parsedTimeout,
      payload,
    };

    const fingerprint = JSON.stringify(requestBody);
    if (!idempotencyRef.current || idempotencyRef.current.fingerprint !== fingerprint) {
      idempotencyRef.current = {
        key: crypto.randomUUID(),
        fingerprint,
      };
    }

    mutation.mutate({
      request: requestBody,
      idempotencyKey: idempotencyRef.current.key,
    });
  };

  return (
    <Modal
      open={open}
      size="lg"
      title="Create Job"
      description="Submit an immediate or delayed job via the transactional outbox."
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" size="sm" onClick={handleClose} disabled={mutation.isPending}>
            Cancel
          </Button>
          <Button
            type="submit"
            form="create-job-form"
            variant="primary"
            size="sm"
            isLoading={mutation.isPending}
          >
            Submit Job
          </Button>
        </>
      }
    >
      <form id="create-job-form" onSubmit={handleSubmit} className="space-y-3" noValidate>
        {isDemo && (
          <div className="rounded border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-900">
            Demo mode active: outbound webhooks and admin operations are disabled; jobs are capped
            (15/min, timeout ≤ 60s, maxRetries ≤ 2, DATA_SYNC ≤ 1,000 records, 1h retention).
          </div>
        )}
        {topError !== null && <ErrorBanner error={topError} />}

        <FormField
          label="Job Name"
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
              onChange={(e) => handleJobTypeChange(e.target.value as JobType)}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="DATA_SYNC">DATA_SYNC</option>
              <option value="REPORT_GENERATION">REPORT_GENERATION</option>
              {!isDemo && <option value="HTTP_WEBHOOK">HTTP_WEBHOOK</option>}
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
              htmlFor={scheduleTypeId}
              className="block text-xs font-medium text-text-secondary"
            >
              Schedule Type
            </label>
            <select
              id={scheduleTypeId}
              value={scheduleType}
              onChange={(e) => setScheduleType(e.target.value as CreateScheduleChoice)}
              className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="IMMEDIATE">IMMEDIATE</option>
              <option value="DELAYED">DELAYED</option>
            </select>
          </div>
        </div>

        {scheduleType === 'DELAYED' && (
          <FormField
            label="Scheduled At (Local Time)"
            name="scheduledAt"
            type="datetime-local"
            required
            value={scheduledAtLocal}
            onChange={(e) => setScheduledAtLocal(e.target.value)}
            error={fieldErrors.scheduledAt}
            hint="Converted to UTC ISO-8601 on submission"
          />
        )}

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
            formatValue={payload.format}
            onChange={handleReportFormatChange}
            payload={payload}
            onPayloadChange={updateReportPayload}
            disabled={mutation.isPending}
          />
        )}

        <JsonPayloadEditor
          id={payloadId}
          value={payload}
          syncKey={payloadSyncKey}
          onChange={(nextValue, validationError) => {
            setPayload(nextValue);
            setPayloadDirty(true);
            setPayloadValidationError(validationError);
            if (!validationError) {
              setFieldErrors((prev) => {
                if (!prev.payload) {
                  return prev;
                }
                const next = { ...prev };
                delete next.payload;
                return next;
              });
            }
          }}
          onResetTemplate={handleResetTemplate}
          error={fieldErrors.payload}
          showValidationErrors={showPayloadValidation}
          disabled={mutation.isPending}
        />
      </form>
    </Modal>
  );
}

