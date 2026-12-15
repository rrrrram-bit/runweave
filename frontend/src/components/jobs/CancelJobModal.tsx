import { useMutation, useQueryClient } from '@tanstack/react-query';
import { cancelJob, jobKeys } from '../../api/jobs';
import type { JobResponse, JobStatus } from '../../api/types';
import { Button, ErrorBanner, Modal, useToast } from '../ui';

const CANCELLABLE_STATUSES = new Set<JobStatus>([
  'PENDING',
  'QUEUED',
  'RETRY_SCHEDULED',
]);

export function isJobCancellable(status: JobStatus): boolean {
  return CANCELLABLE_STATUSES.has(status);
}

export interface CancelJobModalProps {
  job: Pick<JobResponse, 'id' | 'name' | 'status'> | null;
  onClose: () => void;
}

export function CancelJobModal({ job, onClose }: CancelJobModalProps) {
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const mutation = useMutation({
    mutationFn: (jobId: string) => cancelJob(jobId),
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: jobKeys.detail(updated.id) });
      void queryClient.invalidateQueries({ queryKey: jobKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Job cancelled',
        description: `${updated.name} transitioned to CANCELLED.`,
      });
      onClose();
    },
  });

  const handleClose = () => {
    if (mutation.isPending) {
      return;
    }
    mutation.reset();
    onClose();
  };

  return (
    <Modal
      open={Boolean(job)}
      title="Cancel Job"
      description={
        job
          ? `Abort queued or scheduled execution for "${job.name}" (${job.status}).`
          : undefined
      }
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" size="sm" onClick={handleClose} disabled={mutation.isPending}>
            Keep Job
          </Button>
          <Button
            variant="danger"
            size="sm"
            isLoading={mutation.isPending}
            onClick={() => {
              if (job) {
                mutation.mutate(job.id);
              }
            }}
          >
            Confirm Cancel
          </Button>
        </>
      }
    >
      <div className="space-y-3">
        {mutation.isError && <ErrorBanner error={mutation.error} />}
        <p className="text-xs text-text-secondary">
          This transitions the job to <code className="font-mono text-text-primary">CANCELLED</code>{' '}
          and prevents future queued or scheduled dispatch. Jobs already in{' '}
          <code className="font-mono text-text-primary">RUNNING</code> or terminal states cannot be
          cancelled.
        </p>
      </div>
    </Modal>
  );
}

