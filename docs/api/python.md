# Python API

Every name on this page comes from `import rustvello`. The text is taken from the
code, so it describes the version named at the top of the page. The complete list,
with the low-level backend classes, is in the package's type stubs.

## The app

```{eval-rst}
.. autoclass:: rustvello.App
   :members:
```

## Tasks

```{eval-rst}
.. autoclass:: rustvello.TaskHandle
   :members:

.. autoclass:: rustvello.ForeignTaskHandle
   :members:

.. autoexception:: rustvello.Retry
```

## Runs

```{eval-rst}
.. autoclass:: rustvello.Invocation
   :members:

.. autoclass:: rustvello.CurrentInvocation
   :members:
```

## One task after others

```{eval-rst}
.. autoclass:: rustvello.WhenAll
   :members:

.. autofunction:: rustvello.is_run_error
```

## Workflows

```{eval-rst}
.. autofunction:: rustvello.workflow_root

.. autoclass:: rustvello.WorkflowRoot
   :members:

.. autofunction:: rustvello.current_step

.. autoclass:: rustvello.CurrentStep
   :members:

.. autoexception:: rustvello.SignalTimeout
```

## Errors

Every error is a `RustvelloError`. These are the ones your code is most likely to
catch.

| Error                      | When                                                                 |
| -------------------------- | -------------------------------------------------------------------- |
| `PayloadTooLargeError`     | An argument or result is larger than `max_payload_size`              |
| `TaskTimeoutError`         | Raised inside a task when its `timeout` has passed                   |
| `InvocationCancelledError` | The run was cancelled                                                |
| `InvocationNotFoundError`  | No run has this id                                                   |
| `TaskNotRegisteredError`   | This process does not know the task                                  |
| `WorkflowStepMismatch`     | A workflow asks for another step than the one it saved at that place |
| `ConfigurationError`       | A setting is missing or wrong                                        |
| `BrokerError`              | The queue refused a request or cannot be reached                     |
| `StateBackendError`        | The database refused a request or cannot be reached                  |
