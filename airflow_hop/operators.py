"""Operadores Airflow para execuções rastreáveis e canceláveis no Hop."""

from __future__ import annotations

import base64
import re
import time
import zlib
from datetime import timedelta
from typing import Any

import airflow
from airflow.exceptions import AirflowException
from airflow.models import BaseOperator

if tuple(map(int, airflow.__version__.split(".")[:2])) < (3, 0):
    from airflow.utils.context import Context
else:
    from airflow.sdk.definitions.context import Context

from airflow_hop.hooks import HopHook, HopUnavailableError


class HopStatusUnavailableError(AirflowException):
    """O status remoto ficou indisponivel alem da janela tolerada."""


class HopBaseOperator(BaseOperator):
    """Comportamento comum de execução, polling e cancelamento remoto."""

    FINISHED_STATUSES = {"Finished"}
    ERROR_STATUSES = {"Stopped", "Finished (with errors)", "Stopped (with errors)"}
    END_STATUSES = FINISHED_STATUSES | ERROR_STATUSES

    @staticmethod
    def _timeout_policy(dag_timeout, execution_timeout, remote_timeout):
        """Define uma janela para cancelar o Hop antes do limite do DAG.

        As DAGs existentes possuem somente ``dagrun_timeout``.  Deixar a task
        chegar exatamente nesse teto permite que o Airflow mate o worker antes
        de o operador conseguir chamar ``stopWorkflow``.  A política abaixo
        mantém compatibilidade com essas DAGs e reserva cinco minutos (ou 10%
        em execuções curtas) para o cancelamento remoto e a persistência final
        do estado.
        """
        if dag_timeout is None:
            return execution_timeout, remote_timeout

        total_seconds = int(dag_timeout.total_seconds())
        if total_seconds <= 1:
            return execution_timeout, remote_timeout

        grace_seconds = min(300, max(30, total_seconds // 10))
        remote_seconds = max(1, total_seconds - grace_seconds)
        if remote_timeout is None:
            remote_timeout = remote_seconds
        if execution_timeout is None:
            # O limite local e posterior ao remoto: o on_kill continua sendo
            # uma segunda tentativa caso o Hop nao responda ao stop.
            execution_timeout = timedelta(seconds=max(1, remote_seconds + 30))
        return execution_timeout, remote_timeout

    def _configure_hop(
        self,
        *,
        project_path,
        project_name,
        environment_path,
        environment_name,
        hop_config_path,
        log_level,
        hop_conn_id,
        poll_interval,
        remote_timeout,
        status_log_interval,
        http_connect_timeout,
        http_read_timeout,
        status_retry_window,
        status_retry_interval,
    ):
        self.project_path = project_path
        self.project_name = project_name
        self.environment_path = environment_path
        self.environment_name = environment_name
        self.hop_config_path = hop_config_path
        self.log_level = log_level
        self.hop_conn_id = hop_conn_id
        self.poll_interval = max(1, poll_interval)
        self.remote_timeout = remote_timeout
        self.status_log_interval = max(self.poll_interval, status_log_interval)
        self.http_connect_timeout = http_connect_timeout
        self.http_read_timeout = http_read_timeout
        self.status_retry_window = max(0, status_retry_window)
        self.status_retry_interval = max(1, status_retry_interval)
        self.remote_id = None
        self._remote_kind = None
        self._remote_name = None
        self._stop_requested = False

    def _client(self):
        return HopHook(
            self.project_path,
            self.project_name,
            self.environment_path,
            self.environment_name,
            self.hop_config_path,
            self.hop_conn_id,
            self.log_level,
            self.http_connect_timeout,
            self.http_read_timeout,
        ).get_conn()

    def _record(self, context: Context | None, state: str, **extra):
        record = {
            "kind": self._remote_kind,
            "name": self._remote_name,
            "id": self.remote_id,
            "state": state,
            **extra,
        }
        if context and context.get("ti"):
            context["ti"].xcom_push(key="hop_remote_execution", value=record)
        return record

    def _set_remote_execution(self, context: Context, kind: str, name: str, execution_id: str):
        self._remote_kind = kind
        self._remote_name = name
        self.remote_id = execution_id
        # Atributos legados permitem diagnóstico direto por tipo de execução.
        if kind == "workflow":
            self.work_id = execution_id
        else:
            self.pipe_id = execution_id
        self._record(context, "registered")
        self.log.info(
            "HOP_EXECUTION registered kind=%s name=%s id=%s dag_id=%s task_id=%s run_id=%s",
            kind,
            name,
            execution_id,
            context.get("dag").dag_id if context.get("dag") else None,
            self.task_id,
            context.get("run_id"),
        )

    def _stop_remote(self, context: Context | None, reason: str):
        if not self.remote_id or self._stop_requested:
            return
        self._stop_requested = True
        self.log.warning(
            "HOP_EXECUTION stop_requested reason=%s kind=%s name=%s id=%s",
            reason, self._remote_kind, self._remote_name, self.remote_id,
        )
        try:
            client = self._client()
            if self._remote_kind == "workflow":
                response = client.stop_workflow(self._remote_name, self.remote_id)
            else:
                response = client.stop_pipeline_execution(self._remote_name, self.remote_id)
            message = response.get("webresult", {}).get("message", "OK")
            self.log.warning("HOP_EXECUTION stop_accepted id=%s message=%s", self.remote_id, message)
            self._record(context, "stop_requested", reason=reason)
        except Exception as error:  # on_kill nunca deve ocultar a causa original da task
            self.log.error(
                "HOP_EXECUTION stop_failed kind=%s name=%s id=%s error=%s",
                self._remote_kind, self._remote_name, self.remote_id, error,
            )
            self._record(context, "stop_failed", reason=reason, error=str(error))

    def _wait_for_completion(self, context: Context, status_call, reset_status_client):
        started = time.monotonic()
        last_status = None
        last_log_at = 0.0
        status_unavailable_at = None
        while True:
            elapsed = int(time.monotonic() - started)
            if self.remote_timeout is not None and elapsed >= self.remote_timeout:
                self._stop_remote(context, "remote_timeout")
                raise AirflowException(
                    f"Hop excedeu remote_timeout={self.remote_timeout}s: "
                    f"{self._remote_kind}={self._remote_name}, id={self.remote_id}"
                )

            try:
                response = status_call()
            except HopUnavailableError as error:
                now = time.monotonic()
                if status_unavailable_at is None:
                    status_unavailable_at = now
                    self.log.warning(
                        "HOP_EXECUTION status_unavailable kind=%s name=%s id=%s error=%s",
                        self._remote_kind, self._remote_name, self.remote_id, error,
                    )
                unavailable_for = int(now - status_unavailable_at)
                if unavailable_for >= self.status_retry_window:
                    raise HopStatusUnavailableError(
                        f"Hop permaneceu indisponivel por {unavailable_for}s ao consultar "
                        f"{self._remote_kind}={self._remote_name}, id={self.remote_id}"
                    ) from error
                # Uma conexao que excedeu o read timeout nao deve ser reutilizada.
                reset_status_client()
                time.sleep(self.status_retry_interval)
                continue

            if status_unavailable_at is not None:
                self.log.info(
                    "HOP_EXECUTION status_recovered kind=%s name=%s id=%s unavailable_for=%ss",
                    self._remote_kind, self._remote_name, self.remote_id,
                    int(time.monotonic() - status_unavailable_at),
                )
                status_unavailable_at = None
            status = response[f"{self._remote_kind}-status"]
            status_desc = status.get("status_desc", "UNKNOWN")
            now = time.monotonic()
            if status_desc != last_status or now - last_log_at >= self.status_log_interval:
                self.log.info(
                    "HOP_EXECUTION heartbeat kind=%s name=%s id=%s status=%s elapsed=%ss",
                    self._remote_kind, self._remote_name, self.remote_id, status_desc, elapsed,
                )
                self._record(context, status_desc, elapsed_seconds=elapsed)
                last_status = status_desc
                last_log_at = now

            if status_desc in self.END_STATUSES:
                return status
            time.sleep(self.poll_interval)

    def _log_remote_result(self, status):
        status_desc = status.get("status_desc", "UNKNOWN")
        self.log.info(
            "HOP_EXECUTION finished kind=%s name=%s id=%s status=%s",
            self._remote_kind, self._remote_name, self.remote_id, status_desc,
        )
        raw_log = status.get("logging_string")
        if raw_log:
            self._log_logging_string(raw_log)
        if status.get("error_desc"):
            self.log.error("HOP_EXECUTION error id=%s detail=%s", self.remote_id, status["error_desc"])
        if status_desc in self.ERROR_STATUSES:
            raise AirflowException(f"Hop terminou com estado '{status_desc}', id={self.remote_id}")

    def _log_logging_string(self, raw_logging_string):
        try:
            cdata = re.match(r"\<\!\[CDATA\[([^\]]+)\]\]\>", raw_logging_string)
            payload = cdata.group(1) if cdata else raw_logging_string
            decoded = zlib.decompress(base64.b64decode(payload), 16 + zlib.MAX_WBITS).decode("utf-8")
            for line in re.split(r"\r\n|\n|\r", decoded):
                if line:
                    self.log.info("HOP_LOG id=%s %s", self.remote_id, line)
        except Exception as error:
            self.log.warning("HOP_EXECUTION log_decode_failed id=%s error=%s", self.remote_id, error)

    def on_kill(self) -> None:
        """Chamado pelo Airflow em timeout, clear ou encerramento do worker."""
        self._stop_remote(None, "airflow_on_kill")


class HopWorkflowOperator(HopBaseOperator):
    template_fields = ("task_params",)

    def __init__(
        self,
        workflow,
        project_path,
        project_name,
        environment_path,
        environment_name,
        hop_config_path,
        log_level="Basic",
        *args,
        hop_params=None,
        hop_conn_id="hop_default",
        poll_interval=5,
        remote_timeout=None,
        status_log_interval=60,
        http_connect_timeout=5,
        http_read_timeout=30,
        status_retry_window=120,
        status_retry_interval=10,
        **kwargs,
    ):
        dag = kwargs.get("dag")
        execution_timeout, remote_timeout = self._timeout_policy(
            getattr(dag, "dagrun_timeout", None),
            kwargs.get("execution_timeout"),
            remote_timeout,
        )
        if execution_timeout is not None:
            kwargs["execution_timeout"] = execution_timeout
        super().__init__(*args, **kwargs)
        self.workflow = workflow
        self.task_params = hop_params or {}
        self._configure_hop(
            project_path=project_path, project_name=project_name,
            environment_path=environment_path, environment_name=environment_name,
            hop_config_path=hop_config_path, log_level=log_level, hop_conn_id=hop_conn_id,
            poll_interval=poll_interval, remote_timeout=remote_timeout,
            status_log_interval=status_log_interval,
            http_connect_timeout=http_connect_timeout, http_read_timeout=http_read_timeout,
            status_retry_window=status_retry_window, status_retry_interval=status_retry_interval,
        )

    def execute(self, context: Context) -> Any:
        client = self._client()
        registration = client.register_workflow(self.workflow, self.task_params)
        work_id = registration["webresult"]["id"]
        self._set_remote_execution(context, "workflow", self.workflow, work_id)
        try:
            client.start_workflow(self.workflow, work_id)
            status = self._wait_for_completion(
                context, lambda: client.workflow_status(self.workflow, work_id), client.reset_session,
            )
            self._log_remote_result(status)
            self._record(context, "finished")
        except HopStatusUnavailableError:
            # O workflow pode continuar ativo: nao o cancele por uma falha de observacao.
            raise
        except Exception:
            self._stop_remote(context, "operator_exception")
            raise


class HopPipelineOperator(HopBaseOperator):
    template_fields = ("task_params",)

    def __init__(
        self,
        pipeline,
        project_path,
        project_name,
        log_level,
        environment_path,
        environment_name,
        hop_config_path,
        *args,
        pipe_config,
        hop_params=None,
        hop_conn_id="hop_default",
        poll_interval=5,
        remote_timeout=None,
        status_log_interval=60,
        http_connect_timeout=5,
        http_read_timeout=30,
        status_retry_window=120,
        status_retry_interval=10,
        **kwargs,
    ):
        dag = kwargs.get("dag")
        execution_timeout, remote_timeout = self._timeout_policy(
            getattr(dag, "dagrun_timeout", None),
            kwargs.get("execution_timeout"),
            remote_timeout,
        )
        if execution_timeout is not None:
            kwargs["execution_timeout"] = execution_timeout
        super().__init__(*args, **kwargs)
        self.pipeline = pipeline
        self.pipe_config = pipe_config
        self.task_params = hop_params or {}
        self._configure_hop(
            project_path=project_path, project_name=project_name,
            environment_path=environment_path, environment_name=environment_name,
            hop_config_path=hop_config_path, log_level=log_level, hop_conn_id=hop_conn_id,
            poll_interval=poll_interval, remote_timeout=remote_timeout,
            status_log_interval=status_log_interval,
            http_connect_timeout=http_connect_timeout, http_read_timeout=http_read_timeout,
            status_retry_window=status_retry_window, status_retry_interval=status_retry_interval,
        )

    def execute(self, context: Context) -> Any:
        client = self._client()
        registration = client.register_pipeline(self.pipeline, self.pipe_config, self.task_params)
        pipe_id = registration["webresult"]["id"]
        self._set_remote_execution(context, "pipeline", self.pipeline, pipe_id)
        try:
            client.prepare_pipeline_exec(self.pipeline, pipe_id)
            client.start_pipeline_execution(self.pipeline, pipe_id)
            status = self._wait_for_completion(
                context, lambda: client.pipeline_status(self.pipeline, pipe_id), client.reset_session,
            )
            self._log_remote_result(status)
            self._record(context, "finished")
        except HopStatusUnavailableError:
            # O pipeline pode continuar ativo: nao o cancele por uma falha de observacao.
            raise
        except Exception:
            self._stop_remote(context, "operator_exception")
            raise
