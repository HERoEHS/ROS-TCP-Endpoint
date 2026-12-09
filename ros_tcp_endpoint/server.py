#  Copyright 2020 Unity Technologies
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

import rclpy
import socket
import json
import sys
import threading
import importlib
import os

from rclpy.node import Node
from rclpy.parameter import Parameter
from rclpy.executors import MultiThreadedExecutor
from rclpy.serialization import deserialize_message
from rclpy.qos import QoSProfile, QoSDurabilityPolicy, QoSReliabilityPolicy
from std_msgs.msg import Bool, String
from std_srvs.srv import SetBool

from .access_policy import AccessPolicy, default_path
from .tcp_sender import UnityTcpSender
from .client import ClientThread
from .subscriber import RosSubscriber
from .publisher import RosPublisher
from .service import RosService
from .unity_service import UnityService


class TcpServer(Node):
    """
    Initializes ROS node and TCP server.
    """

    def __init__(self, node_name, buffer_size=1024, connections=10, tcp_ip=None, tcp_port=None):
        """
        Initializes ROS node and class variables.

        Args:
            node_name:               ROS node name for executing code
            buffer_size:             The read buffer size used when reading from a socket
            connections:             Max number of queued connections. See Python Socket documentation
        """
        super().__init__(node_name)

        self.declare_parameter("ROS_IP", "0.0.0.0")
        self.declare_parameter("ROS_TCP_PORT", 10000)
        self.declare_parameter("topic_policy_config", "")
        self.declare_parameter("access_policy_config", "")

        # ── 링크 강건화 파라미터 ──────────────────────────────────────────────
        # 무선(로봇 ↔ 조종 단말) 링크에서 연결이 조용히 죽거나 지연이 누적되는 것을 막는다.
        #   TCP_NODELAY  : Nagle 비활성. 조이스틱 명령처럼 작고 잦은 패킷이 최대 40ms 뭉치는 것 방지.
        #   TCP_KEEPALIVE: 죽은 링크(AP 로밍/전원 차단/Wi-Fi 단절)를 keepalive 프로브로 감지해
        #                  커널이 소켓을 끊어준다. 미설정 시 서버 recv 가 무한 대기하며 좀비
        #                  연결이 남고, 재접속하면 클라이언트가 둘로 보인다.
        #                  IDLE + INTVL×CNT ≈ 감지 시간(기본 2 + 1×3 = 5초).
        #   SINGLE_CLIENT: 새 연결을 받으면 이전 연결을 정리한다. 조종 단말은 하나이므로
        #                  재접속 시 좀비 세션이 남아 송신 큐가 갈라지는 것을 막는다.
        # (송신 큐 상한은 topic_policy.yaml 의 default_policy.max_queue_size 가 담당한다 —
        #  별도 파라미터를 두지 않고 기존 정책 설정을 그대로 쓴다.)
        self.declare_parameter("TCP_NODELAY", True)
        self.declare_parameter("TCP_NOTSENT_LOWAT", 16384)
        self.declare_parameter("TCP_KEEPALIVE", True)
        self.declare_parameter("TCP_KEEPIDLE", 2)     # 유휴 후 첫 프로브까지 [s]
        self.declare_parameter("TCP_KEEPINTVL", 1)    # 프로브 간격 [s]
        self.declare_parameter("TCP_KEEPCNT", 3)      # 무응답 허용 프로브 수
        self.declare_parameter("SINGLE_CLIENT", True)

        if tcp_ip:
            self.loginfo("Using ROS_IP override from constructor: {}".format(tcp_ip))
            self.tcp_ip = tcp_ip
        else:
            self.tcp_ip = self.get_parameter("ROS_IP").get_parameter_value().string_value

        if tcp_port:
            self.loginfo("Using ROS_TCP_PORT override from constructor: {}".format(tcp_port))
            self.tcp_port = tcp_port
        else:
            self.tcp_port = self.get_parameter("ROS_TCP_PORT").get_parameter_value().integer_value

        # 토픽 정책 설정 파일 경로 (launch 파라미터로 지정 가능)
        config_path = self.get_parameter("topic_policy_config").get_parameter_value().string_value
        config_path = config_path if config_path else None

        self.tcp_nodelay = self.get_parameter("TCP_NODELAY").get_parameter_value().bool_value
        self.tcp_notsent_lowat = self.get_parameter("TCP_NOTSENT_LOWAT").get_parameter_value().integer_value
        self.tcp_keepalive = self.get_parameter("TCP_KEEPALIVE").get_parameter_value().bool_value
        self.tcp_keepidle = self.get_parameter("TCP_KEEPIDLE").get_parameter_value().integer_value
        self.tcp_keepintvl = self.get_parameter("TCP_KEEPINTVL").get_parameter_value().integer_value
        self.tcp_keepcnt = self.get_parameter("TCP_KEEPCNT").get_parameter_value().integer_value
        self.single_client = self.get_parameter("SINGLE_CLIENT").get_parameter_value().bool_value

        self.unity_tcp_sender = UnityTcpSender(self, config_path=config_path)

        # TCP 허용 목록 (config/access_policy.yaml, docs/access_policy.md). 값은 __init__ 끝에서 읽고,
        # 도는 동안 파일이 바뀌면 다시 읽는다 (reload_access_policy).
        self.access_policy_path = (
            self.get_parameter("access_policy_config").get_parameter_value().string_value or default_path())
        self.access_policy = AccessPolicy()   # off — 파일을 읽기 전, 그리고 처음부터 읽지 못했을 때
        self.access_policy_error = None       # 마지막으로 읽지 못한 까닭 (정책 상태 토픽에 싣는다)
        self._access_policy_stamp = ()        # 적용한 파일의 (수정 시각, 크기). 파일이 없으면 None
        self._access_policy_seen = ()         # 직전에 본 값 — 두 번 같아야 읽는다

        self.node_name = node_name
        self.publishers_table = {}
        self.subscribers_table = {}
        self.ros_services_table = {}
        self.unity_services_table = {}
        self.buffer_size = buffer_size
        self.connections = connections
        self.syscommands = SysCommands(self)
        self.pending_srv_id = None
        self.pending_srv_is_request = False
        self.executor = None

        # Graceful shutdown 지원
        self.server_socket = None
        self.shutdown_event = threading.Event()
        self.client_threads = []
        self.client_threads_lock = threading.Lock()

        # TCP 통신 토글: 노드 시작 시 자동으로 ON(start 에서 set_tcp_enabled(True)).
        # 이후 외부(gui SetBool)로 끄고 켤 수 있다.
        self._tcp_enabled = threading.Event()
        self._socket_lock = threading.Lock()
        self._client_lock = threading.Lock()
        self._client_sockets = {}
        self._server_thread = None
        self._started = False

        status_qos = QoSProfile(
            depth=1,
            reliability=QoSReliabilityPolicy.RELIABLE,
            durability=QoSDurabilityPolicy.TRANSIENT_LOCAL,
        )
        self._enabled_pub = self.create_publisher(Bool, "/ros_tcp_endpoint/enabled", status_qos)
        self._status_pub = self.create_publisher(String, "/ros_tcp_endpoint/status", status_qos)
        # 클라이언트 접속 유무만 담은 경량 신호(True=1개 이상 접속 중).
        # status(String JSON)를 파싱하지 않고도 링크 단절을 감지할 수 있게 한다 —
        # AAM RlModule 이 이 토픽의 True→False 엣지를 외부 조종(TCP 조이스틱) 링크
        # 단절로 보고 RL 보행 안전 시퀀스(감속 → 제자리걸음 → stand)를 즉시 개시한다.
        # (transient_local: 늦게 붙은 구독자도 마지막 상태를 즉시 받는다. 최초 latch 값은
        #  False 이므로 구독 측은 "True 를 한 번이라도 본 뒤의 False" 만 단절로 판정할 것.)
        self._connected_pub = self.create_publisher(Bool, "/ros_tcp_endpoint/connected", status_qos)
        self._enabled_service = self.create_service(
            SetBool, "/ros_tcp_endpoint/set_enabled", self._set_enabled_callback
        )
        # 허용 목록의 상태 (ASH 「보안」 탭이 읽는다). status 와 따로 낸다 — _publish_access_policy 참고.
        self._access_policy_pub = self.create_publisher(String, "/ros_tcp_endpoint/access_policy", status_qos)
        self.reload_access_policy(force=True)


    def start(self, publishers=None, subscribers=None):
        # Claim the port BEFORE publishing status or starting background work.
        # A duplicate process must not stay alive with the same ROS services or
        # publish connected=False while the real endpoint is controlling a robot.
        self._open_server_socket()
        self._started = True
        if publishers is not None:
            self.publishers_table = publishers
        if subscribers is not None:
            self.subscribers_table = subscribers
            # Python에서 미리 등록한 공용 구독은 기존 전달 범위를 유지한다.
            for topic, subscriber in subscribers.items():
                self.unity_tcp_sender.set_topic_type(topic, subscriber.msg)
                self.unity_tcp_sender.subscribe(None, topic)
        self._publish_enabled(False)
        self._publish_access_policy()
        self._server_thread = threading.Thread(target=self.listen_loop)
        # Exit the server thread when the main thread terminates
        self._server_thread.daemon = True
        self._server_thread.start()
        threading.Thread(target=self._watch_access_policy, daemon=True).start()
        # 초기 bind 실패는 start()에서 종료한다. 실행 중 GUI OFF/ON 재시도는 유지한다.
        self.set_tcp_enabled(True)

    # ─── TCP toggle (gui SetBool / mobile 자동으로 on/off) ──────────────────────
    @property
    def tcp_enabled(self):
        return self._tcp_enabled.is_set()

    def _publish_enabled(self, enabled):
        if not rclpy.ok():
            return
        msg = Bool()
        msg.data = bool(enabled)
        self._enabled_pub.publish(msg)
        self._publish_status()

    def _publish_status(self):
        if not rclpy.ok():
            return
        with self._client_lock:
            clients = sorted(
                self._client_sockets.values(), key=lambda item: (item["ip"], item["port"])
            )
        msg = String()
        msg.data = json.dumps({
            "enabled": self.tcp_enabled,
            "listen_ip": self.tcp_ip,
            "listen_port": self.tcp_port,
            "clients": clients,
        })
        self._status_pub.publish(msg)

        # 접속 유무 경량 신호. 상태가 바뀌는 모든 지점(enable/disable, accept,
        # unregister_client)이 이 함수를 거치므로 여기 한 곳에서만 발행하면 된다.
        connected = Bool()
        connected.data = bool(clients)
        self._connected_pub.publish(connected)

    # ─── TCP 허용 목록: 상태 알리기 · 다시 읽기 ────────────────────────────────
    def _publish_access_policy(self):
        """ASH 「보안」 탭이 읽는 정책 상태: 적용 중인 모드, 파일을 읽지 못한 까닭, 목록 밖 요청(최근 몇 개와 전체 수).

        /ros_tcp_endpoint/status 에 싣지 않고 따로 낸다. 그 글은 접속 수만큼 길어지는데 ASH 에코 API 는
        글자열을 1024자에서 자르고, 잘리면 JSON 이 깨져 정책 상태를 통째로 못 읽는다.
        여기 본문은 늘 1024자 미만이다 (docs/access_policy.md 6절)."""
        if not rclpy.ok():
            return
        with self.syscommands._subscriptions_lock:   # 두 스레드가 겹쳐 내어 옛 내용이 마지막에 남지 않게
            policy = self.access_policy
            unlisted, unlisted_count = policy.unlisted()
            body = {
                "mode": policy.mode,
                "sha": policy.sha[:16],   # 읽은 파일의 sha256 앞 16자 — ASH 가 저장한 파일과 같은지 본다
                "error": self.access_policy_error and self.access_policy_error[:120],
                "unlisted": unlisted,   # [[종류, 이름, 요청한 쪽 IP], ...]
                "unlisted_count": unlisted_count,
            }
            msg = String()
            msg.data = json.dumps({"access_policy": body}, ensure_ascii=False)
            # 따옴표 · 제어 글자처럼 JSON 에서 길게 적히는 이름이 섞이면 오래된 것부터 뺀다.
            # 목록이 비면 error 120자가 전부 \uXXXX 로 적혀도 810자쯤이라 여기서 끝난다.
            while len(msg.data) >= 1024 and body["unlisted"]:
                del body["unlisted"][0]
                msg.data = json.dumps({"access_policy": body}, ensure_ascii=False)
            self._access_policy_pub.publish(msg)

    def reload_access_policy(self, force=False):
        """허용 목록 파일이 바뀌었으면 다시 읽는다. True = 새 값을 적용했다. force = 시작할 때의 첫 읽기.

        ASH 「보안」 탭이 이 파일을 고친다. 1 초마다 수정 시각과 크기만 보고, 같은 값을 두 번 본 뒤에
        읽는다 — 쓰는 중인 파일을 반쯤 읽지 않으려는 것이다 (그래서 반영까지 2 초쯤 걸린다).
        읽지 못하거나 틀린 파일이면 쓰던 값을 그대로 둔다. 도는 동안에는 빈 파일 · mode 없는 파일도 틀린
        파일이다 (쓰다 멈춘 파일 때문에 걸려 있던 관문이 조용히 꺼지지 않게). 시작할 때부터 읽지 못하면
        off(예전 동작)다 — 설정 파일 하나 때문에 조종 앱 연결이 통째로 죽는 것보다 낫다고 정했다
        (사용자 규칙 2026-12-09).
        """
        try:
            stat = os.stat(self.access_policy_path)
            stamp = (stat.st_mtime_ns, stat.st_size)
        except OSError:
            stamp = None
        settled = force or stamp == self._access_policy_seen
        self._access_policy_seen = stamp
        if not settled or (stamp == self._access_policy_stamp and not force):
            return False
        try:
            policy = AccessPolicy.load(self.access_policy_path, require_mode=not force)
        except (OSError, ValueError) as error:
            self.access_policy_error = str(error)
            self.logerr("TCP access policy file {} not applied, keeping mode '{}': {}".format(
                self.access_policy_path, self.access_policy.mode, error))
        else:
            # 등록 요청(SysCommands.publish 등)과 같은 잠금 안에서 통째로 바꾼다. 잠금이 없으면 옛 목록으로
            # 통과한 요청이 _prune 뒤에 표에 들어가 enforce 인데 목록 밖 등록이 남는다.
            with self.syscommands._subscriptions_lock:
                policy.inherit(self.access_policy)
                self.access_policy, self.access_policy_error = policy, None
                self.loginfo("TCP access policy mode: {} ({})".format(policy.mode, self.access_policy_path))
                self.syscommands._policy_changed()
        # 적용을 마쳤거나 읽지 못한 까닭을 적은 뒤에만 적는다 — 적용 중 예외가 나면 다음 틱에 다시 해 본다
        self._access_policy_stamp = stamp
        if self._started:
            self._publish_access_policy()
        return self.access_policy_error is None

    def _watch_access_policy(self):
        while not self.shutdown_event.wait(1.0):
            try:
                self.reload_access_policy()
            except Exception as error:  # 감시 스레드가 죽으면 그 뒤로는 파일을 고쳐도 반영되지 않는다
                self.logerr("TCP access policy reload failed: {}".format(error))

    def _open_server_socket(self):
        """ON 전환 시점에만 외부 TCP 포트를 bind/listen 한다."""
        with self._socket_lock:
            if self.server_socket is not None:
                return
            tcp_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                tcp_server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                tcp_server.bind((self.tcp_ip, self.tcp_port))
                tcp_server.listen(self.connections)
                tcp_server.settimeout(0.25)
            except Exception:
                tcp_server.close()
                raise
            self.server_socket = tcp_server

    def _close_server_socket(self):
        with self._socket_lock:
            tcp_server = self.server_socket
            self.server_socket = None
        if tcp_server is not None:
            try:
                tcp_server.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            tcp_server.close()

    def _configure_client_socket(self, conn):
        """accept 된 연결에 지연/단절 대응 소켓 옵션을 적용한다.

        플랫폼에 없는 옵션(TCP_KEEPIDLE 등은 Linux 전용)은 조용히 건너뛴다.
        옵션 설정 실패가 연결 자체를 막아서는 안 되므로 예외는 경고로만 남긴다.
        """
        try:
            if self.tcp_nodelay:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self.tcp_keepalive:
                conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                for opt_name, value in (
                    ("TCP_KEEPIDLE", max(1, self.tcp_keepidle)),
                    ("TCP_KEEPINTVL", max(1, self.tcp_keepintvl)),
                    ("TCP_KEEPCNT", max(1, self.tcp_keepcnt)),
                ):
                    opt = getattr(socket, opt_name, None)
                    if opt is not None:
                        conn.setsockopt(socket.IPPROTO_TCP, opt, value)
        except OSError as exc:
            self.logwarn("Failed to apply socket options: {}".format(exc))
        # 커널에 영상 여러 장을 미리 쌓지 않고 사용자 공간의 최신 프레임을 고를 기회를 남긴다.
        option = getattr(socket, 'TCP_NOTSENT_LOWAT', None)
        if option is not None and self.tcp_notsent_lowat > 0:
            try:
                conn.setsockopt(socket.IPPROTO_TCP, option, self.tcp_notsent_lowat)
            except OSError as exc:
                self.logwarn("TCP_NOTSENT_LOWAT unavailable: {}".format(exc))

    def _drop_other_clients(self, keep_conn):
        """SINGLE_CLIENT 모드: 같은 단말(동일 IP)의 이전 연결만 정리한다.

        조종 단말이 재접속했는데 이전 세션이 좀비로 남아 있으면 송신 큐가 죽은 소켓 쪽으로
        갈라지고(마지막 sender 가 self.queue 를 차지) status/connected 신호도 실제와 어긋난다.

        단, vr(HMD)·joystick 처럼 서로 다른 단말이 각기 다른 IP 로 동시에 붙을 수 있으므로
        '모든' 다른 연결이 아니라 keep_conn 과 같은 IP 의 이전 연결만 끊는다. 다른 IP 를 끊으면
        단말끼리 서로 밀어내며(accept 마다 상대를 종료 → 상대가 재접속 → 다시 종료) 접속이
        무한히 깜빡인다. 재접속 좀비 세션 정리라는 원 목적은 동일 IP 만 대상으로도 달성된다.
        """
        with self._client_lock:
            keep_info = self._client_sockets.get(keep_conn)
            keep_ip = keep_info["ip"] if keep_info else None
            stale = [
                c for c, info in self._client_sockets.items()
                if c is not keep_conn and keep_ip is not None and info["ip"] == keep_ip
            ]
            for conn in stale:
                self._client_sockets.pop(conn, None)
        for conn in stale:
            self.loginfo("Dropping stale connection (new client took over)")
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass

    def _disconnect_clients(self):
        with self._client_lock:
            conns = list(self._client_sockets.keys())
            self._client_sockets.clear()
        for conn in conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            conn.close()

    def unregister_client(self, conn):
        with self._client_lock:
            removed = self._client_sockets.pop(conn, None)
        if removed is not None:
            self._publish_status()
        # 연결 끊김을 먼저 알린다. ROS 구독 해제의 정리 대기가 정지 신호를 늦추면 안 된다.
        self.syscommands._client_disconnected(conn)

    def set_tcp_enabled(self, enabled):
        """TCP 리스닝을 켜고/끈다. OFF 전환 시 모든 클라이언트를 끊는다."""
        enabled = bool(enabled)
        if enabled == self.tcp_enabled:
            if not enabled:
                self._close_server_socket()
                self._disconnect_clients()
            self._publish_enabled(enabled)
            return True, "TCP endpoint is already {}".format("ON" if enabled else "OFF")

        if enabled:
            try:
                self._open_server_socket()
            except OSError as exc:
                self.logerr("Failed to enable TCP endpoint: {}".format(exc))
                self._publish_enabled(False)
                return False, "Failed to open {}:{}: {}".format(self.tcp_ip, self.tcp_port, exc)
            self._tcp_enabled.set()
            self._publish_enabled(True)
            self.loginfo("TCP communication enabled on {}:{}".format(self.tcp_ip, self.tcp_port))
            return True, "TCP endpoint enabled"

        # 이벤트를 먼저 내린 뒤 소켓을 닫아 accept 직후의 연결도 차단한다.
        self._tcp_enabled.clear()
        self._close_server_socket()
        self._disconnect_clients()
        self._publish_enabled(False)
        self.loginfo("TCP communication disabled")
        return True, "TCP endpoint disabled"

    def _set_enabled_callback(self, request, response):
        response.success, response.message = self.set_tcp_enabled(request.data)
        return response

    def listen_loop(self):
        """
            _tcp_enabled 가 켜질 때까지 대기하다가, 켜지면 set_tcp_enabled 가 연 server_socket 으로
            연결을 accept 한다. 각 연결마다 ClientThread 를 만든다.
        """
        self.loginfo("TCP endpoint ready; waiting for enable (/ros_tcp_endpoint/set_enabled)")
        while not self.shutdown_event.is_set():
            if not self._tcp_enabled.wait(timeout=0.25):
                continue
            with self._socket_lock:
                tcp_server = self.server_socket
            if tcp_server is None:
                continue
            try:
                (conn, (ip, port)) = tcp_server.accept()
                reject_connection = False
                with self._client_lock:
                    # OFF 전환과 같은 lock 으로 직렬화해 accept 직후 연결 누수를 막는다.
                    if not self.tcp_enabled:
                        reject_connection = True
                    else:
                        self._client_sockets[conn] = {"ip": ip, "port": port}
                if reject_connection:
                    conn.close()
                    continue
                # 소켓 최적화: 지연 최소화 및 죽은 링크 감지.
                #   SO_KEEPALIVE 만 켜면 리눅스 기본 유휴시간(7200s) 뒤에야 프로브가 나가
                #   실질적으로 감지되지 않는다 → KEEPIDLE/INTVL/CNT 까지 함께 설정한다.
                self._configure_client_socket(conn)
                if self.single_client:
                    self._drop_other_clients(conn)
                self._publish_status()
                client_thread = ClientThread(conn, self, ip, port)
                with self.client_threads_lock:
                    self.client_threads.append(client_thread)
                client_thread.start()
            except socket.timeout:
                continue
            except OSError as e:
                # OFF 전환/종료 시 accept 중인 소켓을 닫으면 정상적으로 발생한다.
                if self.tcp_enabled and not self.shutdown_event.is_set():
                    self.logerr("TCP accept failed: {}".format(e))

    def send_unity_error(self, error):
        self.unity_tcp_sender.send_unity_error(error)

    def send_unity_message(self, topic, message):
        self.unity_tcp_sender.send_unity_message(topic, message)

    def send_unity_serialized_message(self, topic, payload):
        self.unity_tcp_sender.send_unity_serialized_message(topic, payload)

    def send_unity_service(self, topic, service_class, request):
        return self.unity_tcp_sender.send_unity_service_request(topic, service_class, request)

    def send_unity_service_response(self, srv_id, data):
        self.unity_tcp_sender.send_unity_service_response(srv_id, data)

    def handle_syscommand(self, topic, data, client=None):
        name = topic[2:]
        function = getattr(self.syscommands, name, None) if not name.startswith('_') else None
        if not callable(function):
            self.send_unity_error("Don't understand SysCommand.'{}'".format(topic))
            return

        previous = self.syscommands.current_client
        try:
            message_json = data.decode("utf-8")[:-1]
            params = json.loads(message_json)
            # 서비스 요청/응답 명령은 클라이언트 참조 필요
            self.syscommands.current_client = client
            self.syscommands.current_frame = (topic, data)
            function(**params)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            self.send_unity_error("Invalid syscommand data for '{}': {}".format(topic, e))
            self.logerr("Failed to parse syscommand '{}': {}".format(topic, e))
        finally:
            self.syscommands.current_client = previous

    def loginfo(self, text):
        self.get_logger().info(text)

    def logwarn(self, text):
        self.get_logger().warning(text)

    def logerr(self, text):
        self.get_logger().error(text)

    def setup_executor(self):
        """
            Since rclpy.spin() is a blocking call the server needed a way
            to spin all of the relevant nodes at the same time.

            MultiThreadedExecutor allows us to set the number of threads
            needed as well as the nodes that need to be spun.
        """
        num_threads = (
            len(self.publishers_table.keys())
            + len(self.subscribers_table.keys())
            + len(self.ros_services_table.keys())
            + len(self.unity_services_table.keys())
            + 1
        )
        executor = MultiThreadedExecutor(num_threads)

        executor.add_node(self)

        for ros_node in self.publishers_table.values():
            executor.add_node(ros_node)
        for ros_node in self.subscribers_table.values():
            executor.add_node(ros_node)
        for ros_node in self.ros_services_table.values():
            executor.add_node(ros_node)
        for ros_node in self.unity_services_table.values():
            executor.add_node(ros_node)

        self.executor = executor
        executor.spin()

    def unregister_node(self, old_node):
        """
        Safely unregister a node from the executor.
        Handles race condition where executor might still be processing callbacks.
        """
        if old_node is None:
            return

        import time

        # 1. 먼저 executor에서 제거 (spin이 더 이상 이 노드를 처리하지 않도록)
        if self.executor is not None:
            try:
                self.executor.remove_node(old_node)
            except ValueError:
                # 이미 제거된 경우
                pass
            except Exception as e:
                self.logerr(f"Error removing node from executor: {e}")

        # 2. 진행 중인 콜백이 완료되도록 약간의 지연
        time.sleep(0.05)

        # 3. subscription 정리 (unregister 호출)
        try:
            old_node.unregister()
        except Exception as e:
            self.logerr(f"Error unregistering node: {e}")

        # 4. 추가 지연 후 노드 파괴
        time.sleep(0.05)

        try:
            old_node.destroy_node()
        except Exception as e:
            self.logerr(f"Error destroying node: {e}")

    def stop(self):
        """
        Graceful shutdown - 리스닝 종료 + 서버 소켓/클라이언트 연결 정리 + 스레드 join.
        (기존 shutdown() 을 toggle 소켓 정리와 통합한 것.)
        """
        self.loginfo("Initiating graceful shutdown...")
        if not self._started:
            return
        self.shutdown_event.set()
        self._tcp_enabled.clear()
        self._close_server_socket()
        self._disconnect_clients()
        self._publish_enabled(False)

        # listen_loop 스레드 종료 대기
        if self._server_thread is not None:
            self._server_thread.join(timeout=1.0)

        # 클라이언트 스레드들이 종료되길 대기
        with self.client_threads_lock:
            threads = list(self.client_threads)
        for thread in threads:
            thread.join(timeout=1.0)

        self.loginfo("Graceful shutdown complete")

    def destroy_nodes(self):
        """
            Clean up all of the nodes
        """
        # Graceful shutdown 먼저 수행
        self.stop()

        for ros_node in self.publishers_table.values():
            ros_node.destroy_node()
        for ros_node in self.subscribers_table.values():
            ros_node.destroy_node()
        for ros_node in self.ros_services_table.values():
            ros_node.destroy_node()
        for ros_node in self.unity_services_table.values():
            ros_node.destroy_node()

        self.destroy_node()


class SysCommands:
    def __init__(self, tcp_server):
        self.tcp_server = tcp_server
        self._context = threading.local()
        self._subscriptions_lock = threading.RLock()
        # 허용 목록이 거절했거나 걷어 낸 등록 요청 — 목록이 바뀌면 다시 해 본다.
        # (conn, 종류, 이름) → (client, 명령, 내용). 같은 연결 · 같은 이름의 새 요청이 옛 것을 덮는다.
        self._refused = {}
        self._refused_lock = threading.Lock()

    @property
    def current_frame(self):
        return getattr(self._context, 'frame', None)

    @current_frame.setter
    def current_frame(self, frame):
        self._context.frame = frame

    @property
    def current_client(self):
        return getattr(self._context, 'client', None)

    @current_client.setter
    def current_client(self, client):
        self._context.client = client

    def _client_disconnected(self, conn):
        with self._subscriptions_lock:
            topics = self.tcp_server.unity_tcp_sender.unregister_client(conn)
            for topic in topics:
                self._remove_unused_subscriber(topic)
        with self._refused_lock:
            self._refused = {key: entry for key, entry in self._refused.items() if key[0] is not conn}

    def _allowed(self, kind, name):
        """허용 목록 확인. 목록 밖 요청은 이름마다 한 번만 알린다 (같은 요청을 되풀이해 로그와 단말을 채우지 못하게)."""
        policy = self.tcp_server.access_policy
        client = self.current_client
        source = getattr(client, 'incoming_ip', '?')
        allowed, first = policy.allows(kind, name, source)
        if first:
            text = "TCP {} '{}' from {} is not in the access policy{}".format(
                kind, str(name)[:120], source, "" if allowed else "; refused")
            self.tcp_server.logwarn(text)
            if not allowed:  # 거절은 요청한 쪽에만 알린다 (다른 단말의 로그를 채우지 않게)
                self.tcp_server.unity_tcp_sender.send_unity_error(
                    text, conn=getattr(client, 'conn', None))
            if policy.report_full:
                self.tcp_server.logwarn(
                    "TCP access policy: report limit reached; further unlisted requests are not logged")
            self.tcp_server._publish_access_policy()   # 정책 상태 토픽의 「목록 밖 요청」
        if allowed:
            self._forget_refused(client, kind, name)   # 새 요청이 통과했다 — 옛 거절 기록은 버린다
        elif self.current_frame is not None:
            self._keep_refused(client, kind, name, *self.current_frame)
        return allowed

    def _node(self, kind, name, make):
        """등록 노드를 만든다. 못 만들면 요청한 쪽에 거절을 알리고 None 을 돌려준다.

        ROS 규칙에 틀린 이름(한글 · 공백 · 숫자로 시작 · 너무 긴 이름 등)은 노드나 토픽을 만들 때 예외가 난다.
        전에는 그 예외가 수신 스레드(client.run)까지 올라가 그 연결을 끊었다 — 앱이 틀린 이름 하나를 보내면
        연결 신호(/ros_tcp_endpoint/connected)가 꺼지고 보행 안전 시퀀스가 시작된다.
        이름을 미리 검사하지 않고 만들어 보는 까닭: rclpy 의 이름 검사만으로는 실제 실패를 다 맞추지 못한다
        (긴 이름 · rosout 등, docs/access_policy.md 3절)."""
        try:
            return make()
        except Exception as error:
            client = self.current_client
            text = "TCP {} '{}' from {} refused: {}".format(
                kind, str(name)[:120], getattr(client, 'incoming_ip', '?'), str(error)[:200].split('\n')[0])
            self.tcp_server.logwarn(text)
            self.tcp_server.unity_tcp_sender.send_unity_error(text, conn=getattr(client, 'conn', None))
            return None

    @staticmethod
    def _refused_key(client, kind, name):
        return (getattr(client, 'conn', None), kind, str(name)[:256])

    def _keep_refused(self, client, kind, name, command, data):
        key = self._refused_key(client, kind, name)
        with self._refused_lock:
            # ponytail: 상한 256 — 넘친 요청은 앱이 다시 붙을 때 등록된다
            if key in self._refused or len(self._refused) < 256:
                self._refused[key] = (client, command, data)

    def _forget_refused(self, client, kind, name):
        with self._refused_lock:
            self._refused.pop(self._refused_key(client, kind, name), None)

    # 밑줄로 시작한다 — 공개 이름이면 TCP 로 붙은 쪽이 __policy_changed 로 부를 수 있다.
    def _policy_changed(self):
        """허용 목록을 다시 읽은 뒤, 등록 잠금(_subscriptions_lock)을 잡은 채로 부른다
        (reload_access_policy). 연결은 끊지 않는다 — /ros_tcp_endpoint/connected 가 False 로
        떨어지면 보행 안전 시퀀스가 시작된다 (AAM RlModule).

        enforce 면 목록에서 빠진 이름의 등록을 걷는다. 그리고 전에 거절했거나 걷은 등록 가운데 이제
        허용되는 것을 다시 등록한다. 앱은 접속할 때만 등록을 요청하므로, 이것이 없으면 목록에 이름을
        더하거나 모드를 내려도 앱이 다시 붙기 전에는 통하지 않는다."""
        server, policy = self.tcp_server, self.tcp_server.access_policy
        with self._refused_lock:
            before = dict(self._refused)
        if policy.mode == 'enforce':
            self._prune(policy)   # 여기서 실패하면 적어 둔 요청은 그대로 남아 다음 틱에 다시 한다
        with self._refused_lock:
            for key, entry in before.items():
                if self._refused.get(key) is entry:   # 걷으면서 새로 적힌 것은 둔다
                    del self._refused[key]
        for client, command, data in before.values():
            if client is not None:
                # 등록 잠금 안에서 본다: 끊긴 연결의 정리(_client_disconnected)는 같은 잠금을 기다리므로,
                # 여기서 살아 있다고 본 연결이 바로 끊겨도 그 정리가 아래 등록 뒤에 돌아 구독이 남지 않는다.
                with server._client_lock:
                    if client.conn not in server._client_sockets:
                        continue   # 끊긴 연결의 요청
            try:
                server.handle_syscommand(command, data, client)   # 여전히 목록 밖이면 다시 적어 둔다
            except Exception as error:
                server.logerr("TCP access policy: could not redo {}: {}".format(command, error))

    def _prune(self, policy):
        server, sender = self.tcp_server, self.tcp_server.unity_tcp_sender

        def keep(client, kind, name, message_class_name, **values):
            data = json.dumps(dict(values, topic=name, message_name=message_class_name)).encode() + b'\0'
            self._keep_refused(client, kind, name, '__' + kind, data)

        def type_name(message_class):
            return message_class.__module__.split('.')[0] + '/' + message_class.__name__

        for kind, table in (('publish', server.publishers_table), ('ros_service', server.ros_services_table),
                            ('unity_service', server.unity_services_table)):
            for name in [name for name in list(table) if policy.refuses(kind, name)]:
                node = table.pop(name, None)   # 표에서 먼저 뺀다 — 그 뒤 들어오는 프레임은 조용히 버려진다
                if node is None:
                    continue
                # 이 등록들은 연결과 상관없이 남는 것이라 client 없이 적어 둔다 (목록에 다시 들어오면 되살린다)
                if kind == 'publish':
                    keep(None, kind, name, type_name(type(node.msg)), queue_size=node.queue_size, latch=node.latch)
                else:
                    keep(None, kind, name, type_name(node.service_class))
                server.unregister_node(node)
                server.logwarn("TCP {} '{}' removed: no longer in the access policy".format(kind, name[:120]))
        with server.client_threads_lock:
            clients = {client.conn: client for client in server.client_threads}
        with self._subscriptions_lock:
            for name in [name for name in list(server.subscribers_table) if policy.refuses('subscribe', name)]:
                message_name = sender.topic_types.get(name)
                for conn in sender.drop_topic(name):
                    if conn in clients and message_name:
                        keep(clients[conn], 'subscribe', name, message_name)
                self._remove_unused_subscriber(name)
                server.logwarn("TCP subscribe '{}' removed: no longer in the access policy".format(name[:120]))

    def subscribe(self, topic, message_name):
        with self._subscriptions_lock:
            return self._subscribe(topic, message_name)

    def _subscribe(self, topic, message_name):
        if not self._allowed('subscribe', topic):
            return
        if topic == "":
            self.tcp_server.send_unity_error(
                "Can't subscribe to a blank topic name! SysCommand.subscribe({}, {})".format(
                    topic, message_name
                )
            )
            return

        message_class = self._resolve_message_name(message_name)
        if message_class is None:
            self.tcp_server.send_unity_error(
                "SysCommand.subscribe - Unknown message class '{}'".format(message_name)
            )
            return

        client = self.current_client
        sender = self.tcp_server.unity_tcp_sender
        sender.set_topic_type(topic, message_class)
        sender.subscribe(client.conn if client is not None else None, topic)
        old_node = self.tcp_server.subscribers_table.get(topic)
        if old_node is not None and old_node.msg is message_class:
            # Unity repeats registration on reconnect/start. Rebuilding an
            # identical entity sleeps twice in unregister_node and blocks ALL
            # incoming topics on this connection (including controller poses).
            self.tcp_server.loginfo("RegisterSubscriber({}) unchanged; reused".format(topic))
            if hasattr(old_node, 'on_reregistered'):
                old_node.on_reregistered()
            return
        if old_node is not None:
            self.tcp_server.unregister_node(old_node)

        new_subscriber = self._node('subscribe', topic, lambda: RosSubscriber(topic, message_class, self.tcp_server))
        if new_subscriber is None:
            # 노드가 없는 이름을 남기지 않는다 — 옛 노드는 이미 내렸으므로 표와 모든 연결의 구독 기록을 같이 비운다
            # (아래 _publish 의 설명 참고)
            self.tcp_server.subscribers_table.pop(topic, None)
            sender.drop_topic(topic)
            sender.forget_topic(topic)
            return
        self.tcp_server.subscribers_table[topic] = new_subscriber
        if self.tcp_server.executor is not None:
            self.tcp_server.executor.add_node(new_subscriber)

        self.tcp_server.loginfo("RegisterSubscriber({}, {}) OK".format(topic, message_class))

    # 발행 · 서비스 등록도 구독과 같은 잠금 안에서 한다 — 허용 목록 반영(_policy_changed)과 겹치지 않게.
    def publish(self, topic, message_name, queue_size=10, latch=False):
        with self._subscriptions_lock:
            return self._publish(topic, message_name, queue_size, latch)

    def _publish(self, topic, message_name, queue_size=10, latch=False):
        if isinstance(topic, str) and topic.lstrip('/').startswith('ros_tcp_endpoint/'):
            # 엔드포인트 자신의 이름공간(status · connected · access_policy …)에는 모드와 상관없이 TCP 로
            # 발행하지 못한다 — 붙은 쪽이 연결 신호나 정책 상태를 위조하지 못하게 (docs/access_policy.md 9절).
            # 앞 슬래시 없는 이름도 ROS 가 같은 토픽으로 풀기 때문에 같이 막는다.
            client = self.current_client
            text = "TCP publish '{}' from {} refused: /ros_tcp_endpoint/ is the endpoint's own namespace".format(
                topic[:120], getattr(client, 'incoming_ip', '?'))
            self.tcp_server.logwarn(text)
            self.tcp_server.unity_tcp_sender.send_unity_error(text, conn=getattr(client, 'conn', None))
            return
        if not self._allowed('publish', topic):
            return
        if topic == "":
            self.tcp_server.send_unity_error(
                "Can't publish to a blank topic name! SysCommand.publish({}, {})".format(
                    topic, message_name
                )
            )
            return

        message_class = self._resolve_message_name(message_name)
        if message_class is None:
            self.tcp_server.send_unity_error(
                "SysCommand.publish - Unknown message class '{}'".format(message_name)
            )
            return

        old_node = self.tcp_server.publishers_table.get(topic)
        if (old_node is not None and type(old_node.msg) is message_class
                and old_node.queue_size == queue_size and old_node.latch == latch):
            self.tcp_server.loginfo("RegisterPublisher({}) unchanged; reused".format(topic))
            return
        if old_node is not None:
            self.tcp_server.unregister_node(old_node)

        new_publisher = self._node(
            'publish', topic, lambda: RosPublisher(topic, message_class, queue_size=queue_size, latch=latch))
        if new_publisher is None:
            # 다시 등록하다 실패한 경우(예: 틀린 queue_size) 옛 노드는 이미 내렸다. 표에 그 없어진 노드를 남기면
            # 그 토픽의 다음 프레임이 InvalidHandle 로 보낸 쪽 연결을 끊는다 — 표에서 빼 "등록 안 됨"으로 둔다.
            # 새 노드를 먼저 만들 수는 없다: 같은 이름에 타입이 다른 노드를 함께 두지 못하는 RMW 가 있다 (FastDDS).
            self.tcp_server.publishers_table.pop(topic, None)
            return

        self.tcp_server.publishers_table[topic] = new_publisher
        if self.tcp_server.executor is not None:
            self.tcp_server.executor.add_node(new_publisher)

        self.tcp_server.loginfo("RegisterPublisher({}, {}) OK".format(topic, message_class))

    def ros_service(self, topic, message_name):
        with self._subscriptions_lock:
            return self._ros_service(topic, message_name)

    def _ros_service(self, topic, message_name):
        if not self._allowed('ros_service', topic):
            return
        if topic == "":
            self.tcp_server.send_unity_error(
                "RegisterRosService({}, {}) - Can't register a blank topic name!".format(
                    topic, message_name
                )
            )
            return
        message_class = self._resolve_message_name(message_name, "srv")
        if message_class is None:
            self.tcp_server.send_unity_error(
                "RegisterRosService({}, {}) - Unknown service class '{}'".format(
                    topic, message_name, message_name
                )
            )
            return

        old_node = self.tcp_server.ros_services_table.get(topic)
        if old_node is not None:
            self.tcp_server.unregister_node(old_node)

        new_service = self._node('ros_service', topic, lambda: RosService(topic, message_class))
        if new_service is None:
            self.tcp_server.ros_services_table.pop(topic, None)   # 없어진 노드를 표에 남기지 않는다 (_publish 참고)
            return

        self.tcp_server.ros_services_table[topic] = new_service
        if self.tcp_server.executor is not None:
            self.tcp_server.executor.add_node(new_service)

        self.tcp_server.loginfo("RegisterRosService({}, {}) OK".format(topic, message_class))

    def unity_service(self, topic, message_name):
        with self._subscriptions_lock:
            return self._unity_service(topic, message_name)

    def _unity_service(self, topic, message_name):
        if not self._allowed('unity_service', topic):
            return
        if topic == "":
            self.tcp_server.send_unity_error(
                "RegisterUnityService({}, {}) - Can't register a blank topic name!".format(
                    topic, message_name
                )
            )
            return

        message_class = self._resolve_message_name(message_name, "srv")
        if message_class is None:
            self.tcp_server.send_unity_error(
                "RegisterUnityService({}, {}) - Unknown service class '{}'".format(
                    topic, message_name, message_name
                )
            )
            return

        old_node = self.tcp_server.unity_services_table.get(topic)
        if old_node is not None:
            self.tcp_server.unregister_node(old_node)

        new_service = self._node('unity_service', topic, lambda: UnityService(str(topic), message_class, self.tcp_server))
        if new_service is None:
            self.tcp_server.unity_services_table.pop(topic, None)   # 없어진 노드를 표에 남기지 않는다 (_publish 참고)
            return

        self.tcp_server.unity_services_table[topic] = new_service
        if self.tcp_server.executor is not None:
            self.tcp_server.executor.add_node(new_service)

        self.tcp_server.loginfo("RegisterUnityService({}, {}) OK".format(topic, message_class))

    def response(self, srv_id):  # the next message is a service response
        if self.current_client is not None:
            self.current_client.pending_srv_id = srv_id
            self.current_client.pending_srv_is_request = False

    def request(self, srv_id):  # the next message is a service request
        if self.current_client is not None:
            self.current_client.pending_srv_id = srv_id
            self.current_client.pending_srv_is_request = True

    def topic_list(self):
        client = self.current_client
        self.tcp_server.unity_tcp_sender.send_topic_list(
            conn=client.conn if client is not None else None,
            visible=self.tcp_server.access_policy.visible)

    # 밑줄로 시작해야 TCP syscommand 로 불리지 않는다 (handle_syscommand 가 밑줄 이름을 거른다).
    # 공개 이름이면 TCP 로 붙은 쪽이 아무 파이썬 모듈이나 import 시킬 수 있다.
    def _resolve_message_name(self, name, extension="msg"):
        try:
            names = name.split("/")
            module_name = names[0]
            class_name = names[1]
            importlib.import_module(module_name + "." + extension)
            module = sys.modules.get(module_name)
            if module is None:
                self.tcp_server.logerr("Failed to resolve module {}".format(module_name))
                return None
            # getattr은 속성 없으면 AttributeError 발생 (except에서 처리)
            module = getattr(module, extension)
            message_class = getattr(module, class_name)
            return message_class
        except (IndexError, KeyError, AttributeError, ImportError) as e:
            self.tcp_server.logerr("Failed to resolve message name: {}".format(e))
            return None

    def remove_subscriber(self, topic):
        with self._subscriptions_lock:
            client = self.current_client
            self._forget_refused(client, 'subscribe', topic)   # 거절해 둔 구독 요청도 거둔다 (나중에 되살리지 않게)
            self.tcp_server.unity_tcp_sender.unsubscribe(client.conn if client is not None else None, topic)
            self._remove_unused_subscriber(topic)

    def _remove_unused_subscriber(self, topic):
        if topic == "":
            self.tcp_server.send_unity_error(
                "Can't unsubscribe to a blank topic name! SysCommand.remove_subscriber({})".format(
                    topic
                )
            )
            return

        if self.tcp_server.unity_tcp_sender.has_subscribers(topic):
            return
        node = self.tcp_server.subscribers_table.get(topic)
        if node is not None:
            # 먼저 테이블에서 제거
            del self.tcp_server.subscribers_table[topic]

            # 그 다음 노드 정리
            self.tcp_server.unregister_node(node)
            self.tcp_server.loginfo("UnregisterSubscriber({}) OK".format(topic))
            self.tcp_server.unity_tcp_sender.forget_topic(topic)
        else:
            self.tcp_server.logwarn(
                "Topic '{}' was not subscribed, ignoring remove_subscriber request.".format(
                    topic
                )
            )
