from uuid import uuid4

import pytest

from chatgpt_ui_mcp.orchestration import CorrelationId
from chatgpt_ui_mcp.sdk.exceptions import ChatGPTUIError
from chatgpt_ui_mcp.sdk.exceptions import ClientAlreadyStartedError
from chatgpt_ui_mcp.sdk.exceptions import ClientClosedError
from chatgpt_ui_mcp.sdk.exceptions import ClientLifecycleError
from chatgpt_ui_mcp.sdk.exceptions import ClientNotStartedError
from chatgpt_ui_mcp.sdk.exceptions import ConversationBusyError
from chatgpt_ui_mcp.sdk.exceptions import DependencyUnavailableError
from chatgpt_ui_mcp.sdk.exceptions import GenerationTimeoutError
from chatgpt_ui_mcp.sdk.exceptions import IdempotencyConflictError
from chatgpt_ui_mcp.sdk.exceptions import InputRequiredError
from chatgpt_ui_mcp.sdk.exceptions import InternalError
from chatgpt_ui_mcp.sdk.exceptions import InvalidRequestError
from chatgpt_ui_mcp.sdk.exceptions import JobCancelledError
from chatgpt_ui_mcp.sdk.exceptions import JobExpiredError
from chatgpt_ui_mcp.sdk.exceptions import JobFailedError
from chatgpt_ui_mcp.sdk.exceptions import LoginRequiredError
from chatgpt_ui_mcp.sdk.exceptions import NotFoundError
from chatgpt_ui_mcp.sdk.exceptions import ResultNotReadyError
from chatgpt_ui_mcp.sdk.exceptions import SubmissionUncertainError
from chatgpt_ui_mcp.sdk.exceptions import UIContractChangedError
from chatgpt_ui_mcp.sdk.exceptions import WaitTimeoutError
from chatgpt_ui_mcp.sdk.exceptions import WorkerUnavailableError
from chatgpt_ui_mcp.sdk.models import PublicError
from chatgpt_ui_mcp.sdk.models import PublicErrorCode
from chatgpt_ui_mcp.sdk.models import RetryDisposition


_ERROR_TYPES = [
    (PublicErrorCode.INVALID_REQUEST, InvalidRequestError),
    (PublicErrorCode.NOT_FOUND, NotFoundError),
    (PublicErrorCode.IDEMPOTENCY_CONFLICT, IdempotencyConflictError),
    (PublicErrorCode.RESULT_NOT_READY, ResultNotReadyError),
    (PublicErrorCode.WAIT_TIMEOUT, WaitTimeoutError),
    (PublicErrorCode.JOB_FAILED, JobFailedError),
    (PublicErrorCode.JOB_CANCELLED, JobCancelledError),
    (PublicErrorCode.JOB_EXPIRED, JobExpiredError),
    (PublicErrorCode.CONVERSATION_BUSY, ConversationBusyError),
    (PublicErrorCode.LOGIN_REQUIRED, LoginRequiredError),
    (PublicErrorCode.INPUT_REQUIRED, InputRequiredError),
    (PublicErrorCode.SUBMISSION_UNCERTAIN, SubmissionUncertainError),
    (PublicErrorCode.GENERATION_TIMEOUT, GenerationTimeoutError),
    (PublicErrorCode.UI_CONTRACT_CHANGED, UIContractChangedError),
    (PublicErrorCode.WORKER_UNAVAILABLE, WorkerUnavailableError),
    (PublicErrorCode.DEPENDENCY_UNAVAILABLE, DependencyUnavailableError),
    (PublicErrorCode.INTERNAL_ERROR, InternalError),
]
_WRONG_ERROR_CODE_MESSAGE = "NotFoundError requires NOT_FOUND"


def _public_error(code: PublicErrorCode) -> PublicError:
    return PublicError(
        code=code,
        message="Controlled failure.",
        retry=RetryDisposition.NEVER,
        correlation_id=CorrelationId(uuid4()),
    )


@pytest.mark.parametrize(("code", "error_type"), _ERROR_TYPES)
def test_specific_error_with_matching_code(
    code: PublicErrorCode,
    error_type: type[ChatGPTUIError],
) -> None:
    public_error = _public_error(code)

    exception = error_type(public_error)

    assert exception.error is public_error
    assert str(exception) == public_error.message
    assert exception.args == (public_error.message,)


def test_specific_error_with_wrong_code() -> None:
    with pytest.raises(ValueError, match=_WRONG_ERROR_CODE_MESSAGE):
        _ = NotFoundError(_public_error(PublicErrorCode.INTERNAL_ERROR))


def test_base_error_accepts_every_code() -> None:
    for code in PublicErrorCode:
        public_error = _public_error(code)
        assert ChatGPTUIError(public_error).error is public_error


def test_error_property_is_read_only() -> None:
    exception = InternalError(_public_error(PublicErrorCode.INTERNAL_ERROR))
    field_name = "error"

    with pytest.raises(AttributeError):
        setattr(exception, field_name, _public_error(PublicErrorCode.INTERNAL_ERROR))


def test_every_error_code_has_one_specific_exception() -> None:
    assert {code for code, _ in _ERROR_TYPES} == set(PublicErrorCode)


@pytest.mark.parametrize(
    "error_type",
    [
        ClientLifecycleError,
        ClientNotStartedError,
        ClientAlreadyStartedError,
        ClientClosedError,
    ],
)
def test_client_lifecycle_error_is_structured_invalid_request(
    error_type: type[ClientLifecycleError],
) -> None:
    public_error = PublicError(
        code=PublicErrorCode.INVALID_REQUEST,
        message="Invalid client lifecycle operation.",
        retry=RetryDisposition.NEVER,
        correlation_id=CorrelationId(uuid4()),
    )

    exception = error_type(public_error)

    assert isinstance(exception, ChatGPTUIError)
    assert exception.error is public_error
