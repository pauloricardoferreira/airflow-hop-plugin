"""Cliente HTTP resiliente para o Hop Server."""

from __future__ import annotations

import airflow
import requests
import xmltodict
from requests.auth import HTTPBasicAuth
from requests.exceptions import RequestException

AIRFLOW_VERSION = tuple(map(int, airflow.__version__.split(".")[:2]))
if AIRFLOW_VERSION < (3, 0):
    from airflow.hooks.base import BaseHook
else:
    from airflow.sdk.bases.hook import BaseHook

from airflow.exceptions import AirflowException
from airflow_hop.xml import XMLBuilder


class HopUnavailableError(AirflowException):
    """Falha de transporte ao comunicar com o Hop Server.

    Esta excecao permite que o operador diferencie uma resposta invalida do
    Hop de uma indisponibilidade temporaria da rede ou do servidor.
    """


class HopHook(BaseHook):
    """Obtém uma conexão Airflow e cria um cliente REST para o Hop Server."""

    class HopServerConnection:
        PREPARE_PIPELINE_EXEC = "/hop/prepareExec/"
        START_PIPELINE_EXEC = "/hop/startExec/"
        STOP_PIPELINE_EXEC = "/hop/stopPipeline/"
        REGISTER_PIPELINE = "/hop/registerPipeline/"
        PIPELINE_STATUS = "/hop/pipelineStatus/"
        REGISTER_WORKFLOW = "/hop/registerWorkflow/"
        WORKFLOW_STATUS = "/hop/workflowStatus/"
        START_WORKFLOW = "/hop/startWorkflow/"
        STOP_WORKFLOW = "/hop/stopWorkflow/"

        def __init__(self, host, port, username, password, project_path, project_name,
                     environment_name, environment_path, hop_config_path, log_level,
                     connect_timeout=5, read_timeout=30):
            self.host = host
            self.port = port
            self.username = username
            self.password = password
            self.project_path = project_path
            self.project_name = project_name
            self.environment_path = environment_path
            self.environment_name = environment_name
            self.hop_config_path = hop_config_path
            self.log_level = log_level
            self.timeout = (connect_timeout, read_timeout)
            self.session = requests.Session()

        def _url(self, endpoint):
            return f"http://{self.host}:{self.port}{endpoint}"

        def _request(self, method, endpoint, *, params=None, data=None, timeout=None):
            url = self._url(endpoint)
            try:
                response = self.session.request(
                    method, url, params=params, data=data,
                    auth=HTTPBasicAuth(self.username, self.password),
                    timeout=timeout or self.timeout,
                )
                response.raise_for_status()
            except RequestException as error:
                raise HopUnavailableError(
                    f"Hop indisponivel em {method} {url}: {type(error).__name__}: {error}"
                ) from error
            try:
                result = xmltodict.parse(response.text)
            except Exception as error:
                raise AirflowException(f"Resposta invalida do Hop em {method} {url}: {error}") from error
            webresult = result.get("webresult")
            if webresult and "ERROR" in str(webresult.get("result", "")):
                raise AirflowException(
                    f"Hop recusou {method} {endpoint}: {webresult.get('message', 'erro desconhecido')}"
                )
            return result

        def reset_session(self):
            """Descarta conexoes persistentes depois de uma falha de leitura."""
            self.session.close()
            self.session = requests.Session()

        @staticmethod
        def _execution_params(name, execution_id):
            return {"name": name, "id": execution_id, "xml": "Y"}

        def register_pipeline(self, pipe_name, pipe_config, task_params=None):
            xml = XMLBuilder(self.project_path, self.project_name, self.environment_path,
                             self.environment_name, self.hop_config_path,
                             task_params).get_pipeline_xml(pipe_name, pipe_config)
            return self._request("POST", self.REGISTER_PIPELINE, params={"xml": "Y"}, data=xml)

        def prepare_pipeline_exec(self, pipe_name, pipe_id):
            return self._request("GET", self.PREPARE_PIPELINE_EXEC,
                                 params=self._execution_params(pipe_name, pipe_id))

        def start_pipeline_execution(self, pipe_name, pipe_id):
            return self._request("GET", self.START_PIPELINE_EXEC,
                                 params=self._execution_params(pipe_name, pipe_id))

        def pipeline_status(self, pipe_name, pipe_id):
            result = self._request("GET", self.PIPELINE_STATUS,
                                   params=self._execution_params(pipe_name, pipe_id))
            if "webresult" in result:
                raise AirflowException(f"Hop nao encontrou pipeline '{pipe_name}' ({pipe_id})")
            return result

        def stop_pipeline_execution(self, pipe_name, pipe_id, timeout=(5, 10)):
            return self._request("GET", self.STOP_PIPELINE_EXEC,
                                 params=self._execution_params(pipe_name, pipe_id), timeout=timeout)

        def register_workflow(self, workflow_name, task_params=None):
            xml = XMLBuilder(self.project_path, self.project_name, self.environment_path,
                             self.environment_name, self.hop_config_path,
                             task_params).get_workflow_xml(workflow_name)
            return self._request("POST", self.REGISTER_WORKFLOW, params={"xml": "Y"}, data=xml)

        def start_workflow(self, workflow_name, workflow_id):
            return self._request("GET", self.START_WORKFLOW,
                                 params=self._execution_params(workflow_name, workflow_id))

        def workflow_status(self, workflow_name, workflow_id):
            result = self._request("GET", self.WORKFLOW_STATUS,
                                   params=self._execution_params(workflow_name, workflow_id))
            if "webresult" in result:
                raise AirflowException(f"Hop nao encontrou workflow '{workflow_name}' ({workflow_id})")
            return result

        def stop_workflow(self, workflow_name, workflow_id, timeout=(5, 10)):
            return self._request("GET", self.STOP_WORKFLOW,
                                 params=self._execution_params(workflow_name, workflow_id), timeout=timeout)

    def __init__(self, project_path, project_name, environment_path, environment_name,
                 hop_config_path, conn_id="hop_default", log_level="Basic",
                 connect_timeout=5, read_timeout=30):
        self.conn_id = conn_id
        self.connection = self.get_connection(conn_id)
        self.project_path = project_path
        self.project_name = project_name
        self.environment_path = environment_path
        self.environment_name = environment_name
        self.hop_config_path = hop_config_path
        self.log_level = log_level
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.hop_client = None

    def get_conn(self):
        if not self.hop_client:
            self.hop_client = self.HopServerConnection(
                host=self.connection.host, port=self.connection.port,
                username=self.connection.login, password=self.connection.password,
                project_path=self.project_path, project_name=self.project_name,
                environment_name=self.environment_name, environment_path=self.environment_path,
                hop_config_path=self.hop_config_path, log_level=self.log_level,
                connect_timeout=self.connect_timeout, read_timeout=self.read_timeout,
            )
        return self.hop_client
