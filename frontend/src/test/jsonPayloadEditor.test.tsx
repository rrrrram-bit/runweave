import { useState } from 'react';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { JsonPayloadEditor } from '../components/ui';
import { entriesToObject, objectToEntries } from '../components/ui/jsonPayloadUtils';

function Harness({
  initialValue,
  onReset,
  onSubmitSpy,
}: {
  initialValue: Record<string, unknown>;
  onReset?: () => Record<string, unknown>;
  onSubmitSpy?: (payload: Record<string, unknown>, error: string | null) => void;
}) {
  const [value, setValue] = useState<Record<string, unknown>>(initialValue);
  const [error, setError] = useState<string | null>(null);
  const [syncKey, setSyncKey] = useState(0);
  const [showErrors, setShowErrors] = useState(false);

  return (
    <div>
      <JsonPayloadEditor
        value={value}
        syncKey={syncKey}
        onChange={(next, err) => {
          setValue(next);
          setError(err);
        }}
        onResetTemplate={
          onReset
            ? () => {
                const next = onReset();
                setValue(next);
                setError(null);
                setSyncKey((k) => k + 1);
                setShowErrors(false);
              }
            : undefined
        }
        showValidationErrors={showErrors}
      />
      <button
        type="button"
        onClick={() => {
          setShowErrors(true);
          onSubmitSpy?.(value, error);
        }}
      >
        Check Submit
      </button>
    </div>
  );
}

describe('JsonPayloadEditor', () => {
  it('renders Key, Value, Type, and Actions columns and supports empty payloads', async () => {
    const user = userEvent.setup();
    const submitSpy = vi.fn();
    render(<Harness initialValue={{ source: 'orders-db' }} onSubmitSpy={submitSpy} />);

    expect(screen.getByRole('columnheader', { name: 'Key' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Value' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Type' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Actions' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /delete source/i }));
    expect(screen.getByText(/no parameters configured/i)).toBeInTheDocument();
    expect(screen.getByText('Empty object {}')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Check Submit' }));
    expect(submitSpy).toHaveBeenLastCalledWith({}, null);
  });

  it('supports adding, editing, and deleting string, number, boolean, null, object, and array values', async () => {
    const user = userEvent.setup();
    const submitSpy = vi.fn();
    render(<Harness initialValue={{}} onSubmitSpy={submitSpy} />);

    // 1. String
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 1'), 'env');
    await user.type(screen.getByLabelText('Value for env'), 'prod');

    // 2. Number
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 2'), 'retries');
    await user.selectOptions(screen.getByLabelText('Type for retries'), 'number');
    const retriesInput = screen.getByLabelText('Value for retries');
    await user.clear(retriesInput);
    await user.type(retriesInput, '5');

    // 3. Boolean
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 3'), 'dryRun');
    await user.selectOptions(screen.getByLabelText('Type for dryRun'), 'boolean');
    await user.selectOptions(screen.getByLabelText('Value for dryRun'), 'true');

    // 4. Null
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 4'), 'cursor');
    await user.selectOptions(screen.getByLabelText('Type for cursor'), 'null');
    expect(screen.getByLabelText('Value for cursor')).toHaveTextContent('null');

    // 5. Nested Object
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 5'), 'meta');
    await user.selectOptions(screen.getByLabelText('Type for meta'), 'object');
    await user.click(screen.getByRole('button', { name: /add property to meta/i }));
    await user.type(screen.getByLabelText('Key for row 6'), 'region');
    await user.type(screen.getByLabelText('Value for region'), 'us-east-1');

    // 6. Nested Array with nested object and primitive
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 7'), 'tags');
    await user.selectOptions(screen.getByLabelText('Type for tags'), 'array');
    await user.click(screen.getByRole('button', { name: /add item to tags/i }));
    await user.type(screen.getByLabelText('Value for tags[0]'), 'alpha');
    await user.click(screen.getByRole('button', { name: /add item to tags/i }));
    await user.selectOptions(screen.getByLabelText('Type for tags[1]'), 'object');
    await user.click(screen.getByRole('button', { name: /add property to tags\[1\]/i }));
    await user.type(screen.getByLabelText('Key for row 10'), 'priority');
    await user.selectOptions(screen.getByLabelText('Type for priority'), 'number');
    const priorityInput = screen.getByLabelText('Value for priority');
    await user.clear(priorityInput);
    await user.type(priorityInput, '2');

    // Edit existing string & delete a property
    await user.clear(screen.getByLabelText('Value for env'));
    await user.type(screen.getByLabelText('Value for env'), 'staging');
    await user.click(screen.getByRole('button', { name: /delete cursor/i }));

    await user.click(screen.getByRole('button', { name: 'Check Submit' }));
    expect(submitSpy).toHaveBeenLastCalledWith(
      {
        env: 'staging',
        retries: 5,
        dryRun: true,
        meta: { region: 'us-east-1' },
        tags: ['alpha', { priority: 2 }],
      },
      null,
    );
  });

  it('prevents empty keys, duplicate keys (including nested), and invalid numbers while preserving valid internal JSON', async () => {
    const user = userEvent.setup();
    const submitSpy = vi.fn();
    const { container } = render(
      <Harness
        initialValue={{ source: 'orders-db', count: 10, meta: { a: '1' } }}
        onSubmitSpy={submitSpy}
      />,
    );

    const editorRoot = container.querySelector('[data-valid-json]') as HTMLElement;
    expect(JSON.parse(editorRoot.dataset.validJson ?? '{}')).toEqual({
      source: 'orders-db',
      count: 10,
      meta: { a: '1' },
    });

    // Duplicate key at top level
    const countKeyInput = screen.getByLabelText('Key for row 2');
    await user.clear(countKeyInput);
    expect(await screen.findByText('Key cannot be empty')).toBeInTheDocument();

    await user.click(countKeyInput);
    await user.paste('source');
    expect(screen.getAllByText('Duplicate key "source"')).toHaveLength(2);
    // Internal valid JSON remains intact!
    expect(JSON.parse(editorRoot.dataset.validJson ?? '{}')).toEqual({
      source: 'orders-db',
      count: 10,
      meta: { a: '1' },
    });

    // Fix key back to count, test invalid number
    await user.clear(countKeyInput);
    await user.type(countKeyInput, 'count');
    const countValueInput = screen.getByLabelText('Value for count');
    await user.clear(countValueInput);
    await user.type(countValueInput, 'not-a-number');
    expect(screen.getByText('Invalid number value for "count"')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Check Submit' }));
    expect(submitSpy).toHaveBeenLastCalledWith(
      { source: 'orders-db', count: 10, meta: { a: '1' } },
      'Invalid number value for "count"',
    );

    // Fix number and verify nested duplicate key detection
    await user.clear(countValueInput);
    await user.type(countValueInput, '42.5');
    await user.click(screen.getByRole('button', { name: /add property to meta/i }));
    const nestedKeyInput = screen.getByLabelText('Key for row 5');
    await user.type(nestedKeyInput, 'a');
    expect(screen.getAllByText('Duplicate key "a"')).toHaveLength(2);

    // Fix nested key and submit cleanly
    await user.clear(nestedKeyInput);
    await user.type(nestedKeyInput, 'b');
    await user.type(screen.getByLabelText('Value for b'), '2');

    await user.click(screen.getByRole('button', { name: 'Check Submit' }));
    expect(submitSpy).toHaveBeenLastCalledWith(
      { source: 'orders-db', count: 42.5, meta: { a: '1', b: '2' } },
      null,
    );
  });

  it('supports collapsing and expanding nested containers and resetting templates', async () => {
    const user = userEvent.setup();
    render(
      <Harness
        initialValue={{ body: { event: 'order.created' } }}
        onReset={() => ({ body: { event: 'order.created' } })}
      />,
    );

    const table = screen.getByRole('table');
    expect(within(table).getByLabelText('Value for event')).toHaveValue('order.created');

    await user.click(screen.getByRole('button', { name: /collapse body/i }));
    expect(within(table).queryByLabelText('Value for event')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /expand body/i }));
    await user.clear(within(table).getByLabelText('Value for event'));
    await user.type(within(table).getByLabelText('Value for event'), 'order.updated');
    expect(within(table).getByLabelText('Value for event')).toHaveValue('order.updated');

    await user.click(screen.getByRole('button', { name: /reset template/i }));
    expect(within(table).getByLabelText('Value for event')).toHaveValue('order.created');
  });

  it('preserves root and nested __proto__ keys as ordinary own properties without mutating prototypes', async () => {
    const user = userEvent.setup();

    // Direct utility verification for root-level and nested __proto__
    const initialFromJson = JSON.parse(
      '{"__proto__":{"polluted":"root"},"nested":{"__proto__":"inner","ok":true}}',
    ) as Record<string, unknown>;
    const entries = objectToEntries(initialFromJson);
    const rebuilt = entriesToObject(entries);

    expect(Object.getPrototypeOf(rebuilt)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(rebuilt, '__proto__')).toBe(true);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();

    const nested = rebuilt.nested as Record<string, unknown>;
    expect(Object.getPrototypeOf(nested)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(nested, '__proto__')).toBe(true);
    expect(nested['__proto__']).toBe('inner');

    expect(JSON.stringify(rebuilt)).toBe(
      '{"__proto__":{"polluted":"root"},"nested":{"__proto__":"inner","ok":true}}',
    );

    // Interactive editor verification: add root __proto__ and nested __proto__
    const submitSpy = vi.fn();
    render(<Harness initialValue={{}} onSubmitSpy={submitSpy} />);

    // Add root "__proto__" string property
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 1'), '__proto__');
    await user.type(screen.getByLabelText('Value for __proto__'), 'root-val');

    // Add nested object with "__proto__" property
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.type(screen.getByLabelText('Key for row 2'), 'container');
    await user.selectOptions(screen.getByLabelText('Type for container'), 'object');
    await user.click(screen.getByRole('button', { name: /add property to container/i }));
    await user.type(screen.getByLabelText('Key for row 3'), '__proto__');
    const protoValueInputs = screen.getAllByLabelText('Value for __proto__');
    expect(protoValueInputs).toHaveLength(2);
    await user.clear(protoValueInputs[1]!);
    await user.type(protoValueInputs[1]!, 'nested-val');

    await user.click(screen.getByRole('button', { name: 'Check Submit' }));
    const [submittedPayload, submittedError] = submitSpy.mock.calls[0] as [
      Record<string, unknown>,
      string | null,
    ];
    expect(submittedError).toBeNull();
    expect(Object.getPrototypeOf(submittedPayload)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(submittedPayload, '__proto__')).toBe(true);
    expect(Object.getOwnPropertyDescriptor(submittedPayload, '__proto__')?.value).toBe('root-val');

    const submittedContainer = submittedPayload.container as Record<string, unknown>;
    expect(Object.getPrototypeOf(submittedContainer)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(submittedContainer, '__proto__')).toBe(true);
    expect(Object.getOwnPropertyDescriptor(submittedContainer, '__proto__')?.value).toBe(
      'nested-val',
    );
    expect(JSON.stringify(submittedPayload)).toBe(
      '{"__proto__":"root-val","container":{"__proto__":"nested-val"}}',
    );
  });

  it('disables all editing and collapse/expand controls when disabled is true', async () => {
    const user = userEvent.setup();
    const onChange = vi.fn();
    const onReset = vi.fn();
    render(
      <JsonPayloadEditor
        value={{
          body: { event: 'order.created' },
          items: [{ id: 1 }],
        }}
        onChange={onChange}
        onResetTemplate={onReset}
        disabled
      />,
    );

    expect(screen.getByRole('button', { name: /reset template/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /add parameter/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /add property to body/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /add item to items/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /add property to items\[0\]/i })).toBeDisabled();

    const collapseBodyBtn = screen.getByRole('button', { name: /collapse body/i });
    const collapseArrayObjBtn = screen.getByRole('button', { name: /collapse items\[0\]/i });
    expect(collapseBodyBtn).toBeDisabled();
    expect(collapseArrayObjBtn).toBeDisabled();

    await user.click(collapseBodyBtn);
    await user.click(collapseArrayObjBtn);
    expect(screen.getByLabelText('Value for event')).toBeDisabled();
    expect(screen.getByLabelText('Value for id')).toBeDisabled();
    expect(screen.getByLabelText('Type for body')).toBeDisabled();
    expect(screen.getByRole('button', { name: /delete body/i })).toBeDisabled();
    expect(onChange).not.toHaveBeenCalled();
    expect(onReset).not.toHaveBeenCalled();
  });
});
