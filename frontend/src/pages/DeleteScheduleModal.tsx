import { useMutation, useQueryClient } from '@tanstack/react-query';
import { deleteSchedule, scheduleKeys } from '../api/schedules';
import type { ScheduleResponse } from '../api/types';
import { Button, ErrorBanner, Modal, useToast } from '../components/ui';

export interface DeleteScheduleModalProps {
  schedule: Pick<ScheduleResponse, 'id' | 'name' | 'cronExpression'> | null;
  onClose: () => void;
}

export function DeleteScheduleModal({ schedule, onClose }: DeleteScheduleModalProps) {
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const mutation = useMutation({
    mutationFn: (scheduleId: string) => deleteSchedule(scheduleId),
    onSuccess: (_data, scheduleId) => {
      void queryClient.invalidateQueries({ queryKey: scheduleKeys.lists() });
      void queryClient.removeQueries({ queryKey: scheduleKeys.detail(scheduleId) });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Schedule deleted',
        description: schedule ? `${schedule.name} has been permanently removed.` : undefined,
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
      open={Boolean(schedule)}
      title="Delete Schedule"
      description={
        schedule
          ? `Permanently delete recurring schedule "${schedule.name}" (${schedule.cronExpression}).`
          : undefined
      }
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" size="sm" onClick={handleClose} disabled={mutation.isPending}>
            Keep Schedule
          </Button>
          <Button
            variant="danger"
            size="sm"
            isLoading={mutation.isPending}
            onClick={() => {
              if (schedule) {
                mutation.mutate(schedule.id);
              }
            }}
          >
            Confirm Delete
          </Button>
        </>
      }
    >
      <div className="space-y-3">
        {mutation.isError && <ErrorBanner error={mutation.error} />}
        <p className="text-xs text-text-secondary">
          This action permanently deletes the schedule and stops all future recurring executions.
          Existing jobs already spawned by this schedule are preserved.
        </p>
      </div>
    </Modal>
  );
}
