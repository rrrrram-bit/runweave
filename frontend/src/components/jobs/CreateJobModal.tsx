import React, { useEffect, useId, useRef, useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { ApiProblemError } from '../../api/client';
import { createJob, jobKeys } from '../../api/jobs';
import type { CreateJobRequest, JobPriority, JobType } from '../../api/types';
import { Button, ErrorBanner, FormField, Modal, useToast } from '../ui';

const PAYLOAD_TEMPLATES: Record<JobType, string> = {
  HTTP_WEBHOOK: JSON.stringify(
    {
      url: 'https://example.com/webhooks/runweave',
      method: 'POST',
      body: { event: 'order.created' },
    },
    null,
    2,
  ),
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
  REPORT_GENERATION: JSON.stringify(
    {
      reportType: 'daily-reconciliation',
      format: 'PDF',
      sections: 3,
    },
    null,
    2,
  ),
};

type CreateScheduleChoice = 'IMMEDIATE' | 'DELAYED';

export interface CreateJobModalProps {
  open: boolean;
  onClose: () => void;
}

export function CreateJobModal({ open, onClose }: CreateJobModalProps) {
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
  const [maxRetries, setMaxRetries] = useState('3');
  const [initialBackoffMs, setInitialBackoffMs] = useState('5000');
  const [backoffMultiplier, setBackoffMultiplier] = useState('2.0');
  const [timeoutMs, setTimeoutMs] = useState('300000');
  const [payloadText, setPayloadText] = useState(PAYLOAD_TEMPLATES.DATA_SYNC);
  const [payloadDirty, setPayloadDirty] = useState(false);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [topError, setTopError] = useState<unknown>(null);

  const idempotencyRef = useRef<{ key: string; fingerprint: string } | null>(null);

  const resetForm = () => {
    setName('');
    setJobType('DATA_SYNC');
    setPriority('NORMAL');
    setScheduleType('IMMEDIATE');
    setScheduledAtLocal('');
    setMaxRetries('3');
    setInitialBackoffMs('5000');
    setBackoffMultiplier('2.0');
    setTimeoutMs('300000');
    setPayloadText(PAYLOAD_TEMPLATES.DATA_SYNC);
    setPayloadDirty(false);
    setFieldErrors({});
    setTopError(null);
    idempotencyRef.current = null;
  };

  useEffect(() => {
    if (!open) {
      resetForm();
    }
  }, [open]);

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
      setPayloadText(PAYLOAD_TEMPLATES[nextType]);
    }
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

    let parsedPayload: Record<string, unknown> = {};
    try {
      const parsed: unknown = JSON.parse(payloadText);
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        errors.payload = 'Payload must be a JSON object';
      } else {
        parsedPayload = parsed as Record<string, unknown>;
      }
    } catch {
      errors.payload = 'Payload must be valid JSON';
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
      payload: parsedPayload,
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
              <option value="HTTP_WEBHOOK">HTTP_WEBHOOK</option>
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
              }}
              className="font-mono text-[11px] text-accent-primary hover:underline cursor-pointer"
            >
              Reset template
            </button>
          </div>
          <textarea
            id={payloadId}
            rows={6}
            value={payloadText}
            onChange={(e) => {
              setPayloadText(e.target.value);
              setPayloadDirty(true);
            }}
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

