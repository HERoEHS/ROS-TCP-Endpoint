"""TCP 허용 목록: 목록 밖 발행 · 구독 · 서비스 · 토픽 목록이 enforce 에서 막히는지, 그리고 도는 동안 파일을
고치면 연결을 끊지 않고 반영되는지 검증한다."""
import json
import socket
import sys
import threading
from types import SimpleNamespace

import pytest
import rclpy
import yaml

from ros_tcp_endpoint import server as server_module
from ros_tcp_endpoint.access_policy import MAX_REPORTED, AccessPolicy
from ros_tcp_endpoint.client import ClientThread
from ros_tcp_endpoint.server import TcpServer

ALLOWED_PUB = '/aeirobot/vr/cmd_vel'
ALLOWED_SUB = '/aeirobot/teleop/status'
HIDDEN = '/cmd_vel_nav'


def policy(mode):
    return AccessPolicy(mode, publish=[ALLOWED_PUB], subscribe=[ALLOWED_SUB])


def test_shipped_file_loads_and_lists_both_apps():
    shipped = AccessPolicy.load()
    assert shipped.mode == 'log'   # 배포 기본값 — 'enforce' 로 나가면 목록에 빠진 이름을 쓰는 앱 기능이 멈춘다
    assert '/aeirobot/vr/cmd_vel' in shipped.names['publish']            # VR 앱
    assert '/aeirobot/alice_mobile/cmd_vel' in shipped.names['publish']  # 조이스틱 앱
    for name in ('/aeirobot/pico/tracking', '/aeirobot/pico/buttons',    # PICO 앱 -> aeirobot_pico_bridge
                 '/aeirobot/pico/body', '/aeirobot/pico/body_status',
                 '/aeirobot/pico/calibrate'):
        assert name in shipped.names['publish']
    assert '/aeirobot/pico/calibration_status' in shipped.names['subscribe']  # 보정 결과 -> 앱
    assert '/joint_states' in shipped.names['subscribe']
    assert not shipped.names['ros_service'] and not shipped.names['unity_service']


def test_names_match_exactly_and_per_direction():
    enforce = policy('enforce')
    assert enforce.allows('publish', ALLOWED_PUB) == (True, False)
    for kind, name in [
        ('subscribe', ALLOWED_PUB),            # 발행만 열린 이름은 구독하지 못한다
        ('publish', ALLOWED_SUB),              # 구독만 열린 이름에는 보내지 못한다
        ('publish', ALLOWED_PUB[1:]),          # 앞 슬래시를 뺀 이름
        ('publish', ALLOWED_PUB + '/'),
        ('publish', '/aeirobot//vr/cmd_vel'),
        ('publish', ''),
        ('publish', [ALLOWED_PUB]),            # 이름 자리에 글자열이 아닌 값
        ('publish', 7),
        ('ros_service', '/controller_server/set_parameters'),
        ('unity_service', ALLOWED_PUB),
    ]:
        assert enforce.allows(kind, name)[0] is False, (kind, name)


def test_modes_and_report_once():
    assert policy('off').allows('publish', HIDDEN) == (True, False)
    log = policy('log')
    assert log.allows('publish', HIDDEN) == (True, True)
    assert log.allows('publish', HIDDEN) == (True, False)   # 같은 요청은 한 번만 알린다
    enforce = policy('enforce')
    assert enforce.allows('publish', HIDDEN) == (False, True)
    assert enforce.allows('publish', HIDDEN) == (False, False)
    for index in range(MAX_REPORTED + 10):                  # 이름을 바꿔 가며 보내도 기억은 상한까지만
        assert enforce.allows('publish', '/x{}'.format(index))[0] is False
    assert len(enforce._reported) == MAX_REPORTED


def test_bad_config_is_refused(tmp_path):
    assert AccessPolicy(False).mode == 'off'                # 따옴표 없는 YAML off
    with pytest.raises(ValueError):
        AccessPolicy('enforced')
    with pytest.raises(ValueError):
        AccessPolicy('log', publishers=['/a'])              # 키 이름 오타
    with pytest.raises(ValueError):
        AccessPolicy('log', publish='/a')                   # 목록 자리에 글자열 하나
    with pytest.raises(OSError):
        AccessPolicy.load(str(tmp_path / 'missing.yaml'))


def test_unlisted_and_inherit_survive_concurrent_requests():
    """다른 스레드가 목록 밖 요청을 적는 동안 읽어도 터지지 않는다 (dict 를 직접 돌면 RuntimeError)."""
    watched, errors, stop = AccessPolicy('log'), [], threading.Event()

    def reader():
        while not stop.is_set():
            try:
                watched.unlisted()
                AccessPolicy('log').inherit(watched)
            except RuntimeError as error:
                errors.append(error)
                return

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        thread = threading.Thread(target=reader)
        thread.start()
        for index in range(MAX_REPORTED):
            watched.allows('publish', '/n{}'.format(index), '10.0.0.9')
        stop.set()
        thread.join()
    finally:
        sys.setswitchinterval(interval)
    assert errors == []
    assert watched.unlisted() == ([['publish', '/n{}'.format(index), '10.0.0.9']
                                   for index in range(MAX_REPORTED - 6, MAX_REPORTED)], MAX_REPORTED)


@pytest.fixture
def server():
    rclpy.init()
    instance = TcpServer('access_policy_test')
    instance.errors = []       # 접속한 쪽에 보낸 오류 글
    instance.error_conns = []  # 그 오류를 받은 연결
    instance.unity_tcp_sender.send_unity_error = lambda text, conn=None: (
        instance.errors.append(text), instance.error_conns.append(conn))
    yield instance
    instance.destroy_nodes()
    rclpy.shutdown()


def test_enforce_refuses_unlisted_requests(server):
    server.access_policy = policy('enforce')
    client = SimpleNamespace(conn='requester', incoming_ip='10.0.0.9',
                             pending_srv_id=None, pending_srv_is_request=False)

    def command(name, **values):  # TCP 로 들어온 syscommand 와 같은 길
        server.handle_syscommand('__' + name, json.dumps(values).encode() + b'\0', client)

    command('publish', topic=HIDDEN, message_name='geometry_msgs/Twist')
    command('subscribe', topic=HIDDEN, message_name='geometry_msgs/Twist')
    command('ros_service', topic='/controller_server/set_parameters',
            message_name='rcl_interfaces/SetParameters')
    command('unity_service', topic='/fake_service', message_name='std_srvs/SetBool')
    assert not server.publishers_table and not server.subscribers_table
    assert not server.ros_services_table and not server.unity_services_table
    assert len(server.errors) == 4 and all('refused' in text for text in server.errors)
    assert '10.0.0.9' in server.errors[0]
    assert server.error_conns == ['requester'] * 4          # 거절은 요청한 쪽에만 간다

    command('publish', topic=ALLOWED_PUB, message_name='geometry_msgs/TwistStamped')
    command('subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    assert list(server.publishers_table) == [ALLOWED_PUB]
    assert list(server.subscribers_table) == [ALLOWED_SUB]
    assert len(server.errors) == 4


def test_message_name_resolver_is_not_a_syscommand(server):
    import sys
    sys.modules.pop('this', None)
    server.handle_syscommand('__resolve_message_name', b'{"name": "this/x", "extension": "nothing"}\0')
    server.handle_syscommand('___resolve_message_name', b'{"name": "this/x", "extension": "nothing"}\0')
    assert 'this' not in sys.modules                        # 아무 모듈도 import 되지 않았다
    assert len(server.errors) == 2 and all("Don't understand" in text for text in server.errors)


def test_log_mode_changes_nothing(server):
    server.access_policy = policy('log')
    server.syscommands.publish(HIDDEN, 'geometry_msgs/Twist')
    server.syscommands.subscribe(HIDDEN, 'geometry_msgs/Twist')
    assert list(server.publishers_table) == [HIDDEN] and list(server.subscribers_table) == [HIDDEN]
    assert server.unity_tcp_sender.has_subscribers(HIDDEN)
    assert server.errors == []


def test_topic_list_shows_only_listed_topics(server):
    sent = []
    sender = server.unity_tcp_sender
    sender._broadcast_to_all_clients = lambda data, conn=None: sent.append(data)
    server.get_topic_names_and_types = lambda: [
        (ALLOWED_PUB, ['geometry_msgs/msg/TwistStamped']), (HIDDEN, ['geometry_msgs/msg/Twist'])]

    server.access_policy = policy('log')
    server.syscommands.topic_list()
    assert HIDDEN.encode() in sent[-1] and ALLOWED_PUB.encode() in sent[-1]

    server.access_policy = policy('enforce')
    server.syscommands.topic_list()
    assert HIDDEN.encode() not in sent[-1] and ALLOWED_PUB.encode() in sent[-1]


# ─── 도는 동안 파일 고치기 (ASH 「보안」 탭이 하는 일) ───────────────────────────────

def save(path, mode, publish=(), subscribe=()):
    path.write_text(yaml.safe_dump({'mode': mode, 'publish': list(publish), 'subscribe': list(subscribe)}))


def apply(server):
    """감시 스레드의 두 틱 — 같은 수정 시각을 두 번 본 뒤에 읽는다."""
    assert server.reload_access_policy() is False
    return server.reload_access_policy()


def connect(server):
    """접속해 있는 앱 하나를 흉내 낸다 (소켓 없이)."""
    conn = object()
    client = SimpleNamespace(conn=conn, incoming_ip='10.0.0.9', pending_srv_id=None, pending_srv_is_request=False)
    server._client_sockets[conn] = {'ip': client.incoming_ip, 'port': 1}
    server.client_threads.append(client)
    server.unity_tcp_sender.register_client(conn)
    return client


def command(server, client, name, **values):
    server.handle_syscommand('__' + name, json.dumps(values).encode() + b'\0', client)


def test_unreadable_file_at_start_keeps_the_old_behaviour(monkeypatch, tmp_path):
    monkeypatch.setattr(server_module, 'default_path', lambda: str(tmp_path / 'missing.yaml'))
    rclpy.init()
    instance = TcpServer('access_policy_start_test')
    try:
        assert instance.access_policy.mode == 'off' and instance.access_policy_error
        instance.syscommands.publish(HIDDEN, 'geometry_msgs/Twist')
        assert list(instance.publishers_table) == [HIDDEN]
    finally:
        instance.destroy_nodes()
        rclpy.shutdown()


def test_file_is_reread_and_a_bad_file_keeps_the_running_values(server, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce', publish=[ALLOWED_PUB])
    assert apply(server) is True
    assert server.access_policy.mode == 'enforce' and server.access_policy_error is None
    assert server.reload_access_policy() is False           # 바뀐 것이 없으면 다시 읽지 않는다

    path.write_text('mode: nonsense\n')
    assert apply(server) is False
    assert server.access_policy.mode == 'enforce' and 'nonsense' in server.access_policy_error
    assert server.access_policy.refuses('publish', HIDDEN)

    path.unlink()                                           # 파일이 사라져도 쓰던 값 그대로
    assert apply(server) is False and server.access_policy.mode == 'enforce'

    save(path, 'log')
    assert apply(server) is True and server.access_policy.mode == 'log'


def test_policy_topic_reports_mode_error_and_unlisted_requests(server):
    sent, status = [], []
    server._access_policy_pub = SimpleNamespace(publish=sent.append)
    server._status_pub = SimpleNamespace(publish=status.append)
    client = SimpleNamespace(conn='requester', incoming_ip='10.0.0.9', pending_srv_id=None, pending_srv_is_request=False)
    server.access_policy = policy('log')
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist')   # 처음 보는 목록 밖 요청
    assert json.loads(sent[-1].data) == {'access_policy': {
        'mode': 'log', 'sha': '', 'error': None, 'unlisted': [['publish', HIDDEN, '10.0.0.9']], 'unlisted_count': 1}}
    assert status == []                                           # 접속 상태 토픽은 건드리지 않는다
    server._publish_status()
    assert set(json.loads(status[-1].data)) == {'enabled', 'listen_ip', 'listen_port', 'clients'}   # develop 그대로

    # ASH 에코 API 는 글자열을 1024자에서 자른다 — 본문은 늘 그보다 짧아야 한다
    server.access_policy = policy('enforce')
    server.access_policy_error = '오류 "따옴표"\n' * 100
    for index in range(40):                                       # 영문이 아닌 이름 (ensure_ascii 였다면 6배로 늘어난다)
        command(server, client, 'subscribe', topic='/긴이름/' + '가' * 50 + str(index), message_name='std_msgs/Int32')
    body = json.loads(sent[-1].data)['access_policy']
    assert len(sent[-1].data) < 1024 and len(body['unlisted']) == 6 and body['unlisted_count'] == 40
    assert body['unlisted'][-1] == ['subscribe', '/긴이름/' + '가' * 50 + '39', '10.0.0.9']
    assert len(body['error']) == 120
    for index in range(6):                                        # JSON 에서 길게 적히는 글자만으로 된 이름
        command(server, client, 'subscribe', topic='\x01"' * 29 + str(index), message_name='std_msgs/Int32')
    body = json.loads(sent[-1].data)['access_policy']
    assert len(sent[-1].data) < 1024 and body['unlisted'] and body['unlisted_count'] == 46
    server.access_policy_error = '\x01' * 500                     # 최악: 목록을 다 빼고도 남는 것은 error 뿐
    server._publish_access_policy()
    assert len(sent[-1].data) < 1024 and json.loads(sent[-1].data)['access_policy']['mode'] == 'enforce'


def test_long_names_are_cut_in_refusal_text(server):
    server.access_policy = policy('enforce')
    server.syscommands.publish('/x' * 400, 'geometry_msgs/Twist')
    assert len(server.errors) == 1 and len(server.errors[0]) < 250


def test_endpoint_namespace_is_never_published_over_tcp(server):
    """엔드포인트 자신의 상태 토픽은 모드와 상관없이, 목록에 있어도 TCP 로 발행하지 못한다."""
    client = SimpleNamespace(conn='requester', incoming_ip='10.0.0.9', pending_srv_id=None, pending_srv_is_request=False)
    names = ('/ros_tcp_endpoint/status', 'ros_tcp_endpoint/connected', '/ros_tcp_endpoint/access_policy')
    for mode in ('enforce', 'log', 'off'):
        server.access_policy = AccessPolicy(mode, publish=list(names))
        for name in names:
            command(server, client, 'publish', topic=name, message_name='std_msgs/String')
    assert not server.publishers_table
    assert len(server.errors) == 9 and all("endpoint's own namespace" in text for text in server.errors)
    assert set(server.error_conns) == {'requester'}
    command(server, client, 'subscribe', topic=names[0], message_name='std_msgs/String')   # 읽기는 그대로 (off)
    assert list(server.subscribers_table) == [names[0]]


def test_policy_change_hook_is_not_a_syscommand(server):
    server.handle_syscommand('__policy_changed', b'{}\0')
    server.handle_syscommand('___policy_changed', b'{}\0')
    assert len(server.errors) == 2 and all("Don't understand" in text for text in server.errors)


def test_registration_waits_for_the_policy_lock(server):
    """발행 · 서비스 등록은 허용 목록 반영과 같은 잠금을 쓴다 (옛 목록으로 통과한 요청이 정리 뒤에 등록되지 않게)."""
    lock = server.syscommands._subscriptions_lock
    for name, message_name, table in (
            ('publish', 'geometry_msgs/Twist', server.publishers_table),
            ('ros_service', 'std_srvs/SetBool', server.ros_services_table),
            ('unity_service', 'std_srvs/SetBool', server.unity_services_table)):
        done = threading.Event()
        thread = threading.Thread(
            target=lambda: (getattr(server.syscommands, name)('/lock_' + name, message_name), done.set()))
        with lock:                                                # 허용 목록 반영이 도는 중
            thread.start()
            assert not done.wait(0.3) and not table
        thread.join(10)
        assert done.is_set() and list(table) == ['/lock_' + name]


def test_empty_file_is_off_at_start_but_not_applied_while_running(monkeypatch, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    path.write_text('')                                           # 배포 도커가 이미지에 원본이 없을 때 심는 빈 파일
    monkeypatch.setattr(server_module, 'default_path', lambda: str(path))
    rclpy.init()
    instance = TcpServer('access_policy_empty_test')
    try:
        assert instance.access_policy.mode == 'off' and instance.access_policy_error is None
        save(path, 'enforce', publish=[ALLOWED_PUB])
        assert apply(instance) is True
        for text in ('', '# 주석만 남았다\n', 'publish: []\n'):    # 쓰다 멈춘 파일 · mode 없는 파일
            path.write_text(text)
            assert apply(instance) is False
            assert instance.access_policy.mode == 'enforce' and 'no mode' in instance.access_policy_error
            assert instance.access_policy.refuses('publish', HIDDEN)
    finally:
        instance.destroy_nodes()
        rclpy.shutdown()


def test_a_failed_apply_is_tried_again_on_the_next_tick(server, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce', publish=[ALLOWED_PUB])
    real, calls = server.syscommands._policy_changed, []

    def flaky():
        calls.append(None)
        if len(calls) == 1:
            raise RuntimeError('boom')
        real()

    server.syscommands._policy_changed = flaky
    assert server.reload_access_policy() is False
    with pytest.raises(RuntimeError):
        server.reload_access_policy()
    assert server.reload_access_policy() is True and len(calls) == 2
    assert server.reload_access_policy() is False and len(calls) == 2   # 적용한 뒤로는 다시 읽지 않는다


def test_list_changes_apply_without_reconnecting(server, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce', publish=[ALLOWED_PUB], subscribe=[ALLOWED_SUB])
    assert apply(server)
    client = connect(server)
    sender = server.unity_tcp_sender

    command(server, client, 'publish', topic=ALLOWED_PUB, message_name='geometry_msgs/TwistStamped')
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist', queue_size=3)
    assert list(server.publishers_table) == [ALLOWED_PUB]        # HIDDEN 은 거절

    save(path, 'enforce', publish=[ALLOWED_PUB, HIDDEN], subscribe=[ALLOWED_SUB])   # 이름을 더한다
    assert apply(server)
    assert set(server.publishers_table) == {ALLOWED_PUB, HIDDEN}  # 앱이 다시 붙지 않아도 등록된다
    assert server.publishers_table[HIDDEN].queue_size == 3

    save(path, 'enforce', publish=[HIDDEN])                       # 이름을 뺀다 (발행 · 구독 하나씩)
    assert apply(server)
    assert list(server.publishers_table) == [HIDDEN] and not server.subscribers_table
    assert not sender.has_subscribers(ALLOWED_SUB)
    assert client.conn in server._client_sockets                  # 연결은 그대로

    save(path, 'enforce', publish=[ALLOWED_PUB, HIDDEN], subscribe=[ALLOWED_SUB])   # 되돌린다
    assert apply(server)
    assert set(server.publishers_table) == {ALLOWED_PUB, HIDDEN}
    assert list(server.subscribers_table) == [ALLOWED_SUB] and sender.wants_topic(client.conn, ALLOWED_SUB)

    save(path, 'enforce')                                         # 전부 막았다가
    assert apply(server) and not server.publishers_table and not server.subscribers_table
    save(path, 'log')                                             # 모드를 내리면 전부 돌아온다
    assert apply(server)
    assert set(server.publishers_table) == {ALLOWED_PUB, HIDDEN}
    assert list(server.subscribers_table) == [ALLOWED_SUB]


def test_removed_services_come_back_when_listed_again(server, tmp_path):
    from std_srvs.srv import SetBool, Trigger
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)

    def write(**lists):
        path.write_text(yaml.safe_dump(dict(lists, mode='enforce')))

    write(ros_service=['/svc'], unity_service=['/unity_svc'])
    assert apply(server)
    client = connect(server)
    command(server, client, 'ros_service', topic='/svc', message_name='std_srvs/SetBool')
    command(server, client, 'unity_service', topic='/unity_svc', message_name='std_srvs/Trigger')
    assert list(server.ros_services_table) == ['/svc'] and list(server.unity_services_table) == ['/unity_svc']
    write()                                                       # 목록에서 뺀다
    assert apply(server) and not server.ros_services_table and not server.unity_services_table
    write(ros_service=['/svc'], unity_service=['/unity_svc'])     # 다시 넣는다 — 앱이 다시 붙지 않아도 돌아온다
    assert apply(server)
    assert server.ros_services_table['/svc'].service_class is SetBool
    assert server.unity_services_table['/unity_svc'].service_class is Trigger


def test_a_withdrawn_or_replaced_request_is_not_redone(server, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce')
    assert apply(server)
    client = connect(server)
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    command(server, client, 'remove_subscriber', topic=ALLOWED_SUB)   # 앱이 그 구독을 거뒀다
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist')
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/TwistStamped')   # 같은 이름을 다른 형식으로
    assert len(server.syscommands._refused) == 1
    save(path, 'enforce', publish=[HIDDEN], subscribe=[ALLOWED_SUB])
    assert apply(server)
    assert not server.subscribers_table and not server.unity_tcp_sender.wants_topic(client.conn, ALLOWED_SUB)
    assert type(server.publishers_table[HIDDEN].msg).__name__ == 'TwistStamped'   # 마지막 요청이 남는다


def test_requests_of_a_closed_connection_are_not_redone(server, tmp_path):
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce')
    assert apply(server)
    client = connect(server)
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    with server._client_lock:
        server._client_sockets.pop(client.conn)                   # 앱이 떠났고, 그 정리(_client_disconnected)는 아직 돌지 않았다
    save(path, 'log')
    assert apply(server) and not server.subscribers_table


def test_frames_for_a_refused_name_are_dropped_quietly(server):
    host, peer = socket.socketpair()
    client = ClientThread(host, server, 'policy-test', 0)
    try:
        server.access_policy = policy('enforce')
        client.dispatch(HIDDEN, b'')
        assert server.errors == []                                # 프레임마다 오류를 뿌리지 않는다
        server.access_policy = policy('log')
        client.dispatch(HIDDEN, b'')
        assert len(server.errors) == 1 and 'Not registered' in server.errors[0]   # 예전 동작 그대로
    finally:
        host.close()
        peer.close()


def test_a_publisher_removed_mid_frame_does_not_drop_the_connection(server):
    host, peer = socket.socketpair()
    client = ClientThread(host, server, 'policy-test', 0)

    class Removed:   # 허용 목록이 바뀌어 보내는 도중에 걷힌 등록
        def send(self, data):
            server.publishers_table.pop(HIDDEN, None)
            raise RuntimeError('publisher destroyed')

    class Broken:    # 표에 그대로 있는데 나는 예외는 예전처럼 올라간다
        def send(self, data):
            raise RuntimeError('other failure')

    try:
        server.publishers_table[HIDDEN] = Removed()
        client.dispatch(HIDDEN, b'')
        server.publishers_table[HIDDEN] = Broken()
        with pytest.raises(RuntimeError, match='other failure'):
            client.dispatch(HIDDEN, b'')
    finally:
        server.publishers_table.pop(HIDDEN, None)
        host.close()
        peer.close()


def test_lookups_of_missing_names_answer_as_before(server):
    sender = server.unity_tcp_sender
    server.syscommands.publish(ALLOWED_PUB, 'geometry_msgs/TwistStamped')
    assert sender.get_registered_topic(ALLOWED_PUB) is server.publishers_table[ALLOWED_PUB]
    assert sender.get_registered_topic('/not_registered') is None
    host, peer = socket.socketpair()
    try:
        ClientThread(host, server, 'policy-test', 0).send_ros_service_request(1, '/not_registered', b'')
        assert len(server.errors) == 1 and 'is not registered' in server.errors[0]
    finally:
        host.close()
        peer.close()


def test_a_name_ros_rejects_is_refused_and_the_connection_stays(server):
    """ROS 규칙에 틀린 이름은 그 요청만 거절한다. 전에는 노드를 만들다 난 예외가 수신 스레드까지 올라가
    그 연결이 끊겼다 (연결 신호가 꺼지면 보행 안전 시퀀스가 시작된다)."""
    client = connect(server)
    bad = ('/0abc', '/customer/도구', '/a b', '/x' * 130)   # 숫자로 시작 · 한글 · 공백 · 너무 긴 이름
    for name in bad:   # 예외가 handle_syscommand 밖으로 나오면 여기서 시험이 깨진다
        command(server, client, 'publish', topic=name, message_name='geometry_msgs/Twist')
        command(server, client, 'subscribe', topic=name, message_name='geometry_msgs/Twist')
        command(server, client, 'ros_service', topic=name, message_name='std_srvs/SetBool')
        command(server, client, 'unity_service', topic=name, message_name='std_srvs/SetBool')
    assert not server.publishers_table and not server.subscribers_table
    assert not server.ros_services_table and not server.unity_services_table
    assert len(server.errors) == 4 * len(bad) and all('refused' in text for text in server.errors)
    assert set(server.error_conns) == {client.conn}                       # 거절은 요청한 쪽에만 간다
    assert all(len(text) < 400 for text in server.errors)
    sender = server.unity_tcp_sender
    assert not any(sender.has_subscribers(name) for name in bad)         # 노드 없는 구독이 남지 않는다
    assert not set(bad) & set(sender.topic_types)

    command(server, client, 'publish', topic=ALLOWED_PUB, message_name='geometry_msgs/TwistStamped')
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    assert list(server.publishers_table) == [ALLOWED_PUB]                 # 같은 연결의 다음 요청은 그대로 된다
    assert list(server.subscribers_table) == [ALLOWED_SUB]
    assert sender.has_subscribers(ALLOWED_SUB)


def test_a_failed_reregistration_leaves_no_dead_node(server):
    """이미 등록된 이름을 틀린 값으로 다시 등록하면 옛 노드는 내려가고 새 노드는 못 만든다. 그때 표에 없어진 노드가
    남으면 그 토픽의 다음 프레임이 보낸 쪽 연결을 끊는다 — 표에서 빠져 "등록 안 됨"이 되어야 한다."""
    from geometry_msgs.msg import Twist
    from rclpy.serialization import serialize_message
    client = connect(server)
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist')
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist', queue_size=-1)
    assert len(server.errors) == 1 and 'refused' in server.errors[0]
    assert HIDDEN not in server.publishers_table
    host, peer = socket.socketpair()
    try:
        ClientThread(host, server, 'policy-test', 0).dispatch(HIDDEN, serialize_message(Twist()))   # 예외 없이 지나간다
    finally:
        host.close()
        peer.close()
    command(server, client, 'publish', topic=HIDDEN, message_name='geometry_msgs/Twist')   # 올바르게 다시 등록하면 된다
    assert HIDDEN in server.publishers_table

    # 구독도 같다: 실패하면 표와 구독 기록이 함께 비워진다
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Int32')
    real = server.syscommands._node
    server.syscommands._node = lambda kind, name, make: None
    command(server, client, 'subscribe', topic=ALLOWED_SUB, message_name='std_msgs/Bool')
    server.syscommands._node = real
    assert ALLOWED_SUB not in server.subscribers_table
    assert not server.unity_tcp_sender.has_subscribers(ALLOWED_SUB) and ALLOWED_SUB not in server.unity_tcp_sender.topic_types


def test_requests_kept_for_later_survive_a_failed_apply(server, tmp_path):
    """목록을 반영하다 실패해도, 거절해 적어 둔 요청은 남아 다음 틱에 다시 등록된다."""
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'enforce')
    assert apply(server)
    client = connect(server)
    command(server, client, 'publish', topic=ALLOWED_PUB, message_name='geometry_msgs/TwistStamped')   # 거절 — 적어 둔다
    assert not server.publishers_table
    real, calls = server.syscommands._prune, []

    def flaky(policy):
        calls.append(None)
        if len(calls) == 1:
            raise RuntimeError('boom in prune')
        real(policy)

    server.syscommands._prune = flaky
    save(path, 'enforce', publish=[ALLOWED_PUB])
    assert server.reload_access_policy() is False
    with pytest.raises(RuntimeError):
        server.reload_access_policy()
    assert not server.publishers_table
    assert server.reload_access_policy() is True
    assert list(server.publishers_table) == [ALLOWED_PUB]


def test_policy_topic_carries_the_hash_of_the_file_it_applied(server, tmp_path):
    """상태 토픽의 sha 는 노드가 읽어 적용한 파일의 것이다 — ASH 가 저장한 파일과 맞춰 「적용 중」을 말한다.
    읽지 못한 파일로는 바뀌지 않는다 (쓰던 값의 sha 가 남는다)."""
    import hashlib
    sent = []
    server._access_policy_pub = SimpleNamespace(publish=sent.append)
    path = tmp_path / 'access_policy.yaml'
    server.access_policy_path = str(path)
    save(path, 'log', publish=[ALLOWED_PUB])
    assert apply(server)
    server._publish_access_policy()
    applied = hashlib.sha256(path.read_bytes()).hexdigest()[:16]
    assert json.loads(sent[-1].data)['access_policy']['sha'] == applied
    path.write_text('mode: [broken\n')
    assert not apply(server)
    server._publish_access_policy()
    assert json.loads(sent[-1].data)['access_policy']['sha'] == applied and json.loads(sent[-1].data)['access_policy']['error']
