"""TCP 로 붙은 쪽이 쓸 수 있는 이름의 허용 목록.

엔드포인트는 TCP 요청을 자기 ROS 권한으로 대신 해 준다. 목록이 없으면 TCP 포트 하나가
ROS 그래프 전체(모든 토픽 · 서비스 · 파라미터)로 가는 문이 된다.

이름은 글자 그대로만 맞춘다. 와일드카드도 이름 정리도 하지 않으므로, 비슷하게 쓴 이름으로
목록을 돌아갈 수 없다.

왜 이렇게 했는지와 고칠 때 볼 것은 docs/access_policy.md 에 있다.
"""
import hashlib
import os

import yaml

MODES = ('off', 'log', 'enforce')
KINDS = ('publish', 'subscribe', 'ros_service', 'unity_service')
DEFAULT_PATH = os.path.join(os.path.dirname(__file__), 'config', 'access_policy.yaml')
# 목록 밖 요청을 기억하는 수의 상한. 이름을 바꿔 가며 보내도 메모리 · 로그가 끝없이 늘지 않는다.
MAX_REPORTED = 1024
# 정책 상태 토픽(/ros_tcp_endpoint/access_policy)에 싣는 목록 밖 요청 — 최근 6개, 이름 60자까지.
# ASH 는 이 토픽을 에코 API 로 읽는데 글자열을 1024자에서 자른다. 본문 전체가 그 안에 들어가야 한다.
MAX_STATUS = 6
MAX_STATUS_NAME = 60


def default_path():
    """설치된 share 쪽 파일이 있으면 그것, 없으면 패키지 옆 파일.

    배포 도커는 기기의 설정 파일을 share/ros_tcp_endpoint/config/access_policy.yaml 자리에 마운트하고,
    개발 워크스페이스(--symlink-install)는 그 자리가 소스 파일로 가는 링크다. 어느 쪽이든 ASH 「보안」 탭이
    고친 파일을 읽게 된다."""
    try:
        from ament_index_python.packages import get_package_share_directory
        shared = os.path.join(get_package_share_directory('ros_tcp_endpoint'), 'config', 'access_policy.yaml')
        if os.path.isfile(shared):
            return shared
    except Exception:  # 설치하지 않고 소스에서 바로 돌릴 때 (시험 등)
        pass
    return DEFAULT_PATH


class AccessPolicy:
    def __init__(self, mode='off', **names):
        if mode is False:  # YAML 1.1 은 따옴표 없는 off 를 False 로 읽는다
            mode = 'off'
        if mode not in MODES:
            raise ValueError('access policy mode must be one of {}, got {!r}'.format(MODES, mode))
        unknown = sorted(set(names) - set(KINDS))
        if unknown:
            raise ValueError('unknown access policy keys: {}'.format(unknown))
        self.mode = mode
        self.names = {}
        for kind in KINDS:
            listed = names.get(kind) or []
            # 목록 자리에 글자열 하나를 쓰면 글자 낱개가 이름이 된다 — 그런 파일은 받지 않는다
            if not isinstance(listed, list) or not all(isinstance(name, str) for name in listed):
                raise ValueError('access policy {} must be a list of names'.format(kind))
            self.names[kind] = frozenset(listed)
        self._reported = {}  # (kind, name) → 요청한 쪽 IP — 넣은 순서대로
        # 읽은 파일 바이트의 sha256 (load 가 채운다). 상태 토픽으로 내어, 화면이 모드만이 아니라
        # "저장한 바로 그 파일을 노드가 읽었다"를 확인하게 한다. 파일에서 오지 않은 정책은 빈 글이다.
        self.sha = ''

    @classmethod
    def load(cls, path=None, require_mode=False):
        """읽지 못하면 OSError, 내용이 틀리면 ValueError. 무엇을 할지는 부르는 쪽이 정한다.

        require_mode: 빈 파일 · mode 없는 파일을 틀린 파일로 본다. 도는 동안 다시 읽을 때 쓴다 —
        쓰다가 멈춘 파일(빈 파일) 때문에 걸려 있던 관문이 조용히 꺼지면 안 된다. 시작할 때는 빈 파일을
        off 로 읽는다 (배포 도커가 이미지에 원본이 없으면 빈 파일을 심어 둔다)."""
        with open(path or DEFAULT_PATH, 'rb') as f:
            raw = f.read()
        try:
            data = yaml.safe_load(raw)
        except yaml.YAMLError as error:
            raise ValueError('access policy is not valid YAML: {}'.format(error)) from None
        if data is None:
            data = {}
        if not isinstance(data, dict) or not all(isinstance(key, str) for key in data):
            raise ValueError('access policy must be a mapping of mode and name lists')
        if require_mode and 'mode' not in data:
            raise ValueError('access policy file is empty or has no mode')
        policy = cls(**data)
        policy.sha = hashlib.sha256(raw).hexdigest()
        return policy

    def refuses(self, kind, name):
        """이 요청을 막는지만 본다 (기록하지 않는다)."""
        return self.mode == 'enforce' and not (isinstance(name, str) and name in self.names[kind])

    def allows(self, kind, name, source='?'):
        """(통과시킬지, 처음 보는 목록 밖 요청인지) 를 돌려준다. source = 요청한 쪽 IP (기록용)."""
        if self.mode == 'off' or (isinstance(name, str) and name in self.names[kind]):
            return True, False
        key = (kind, str(name)[:256])  # 이름 자리에 글자열이 아닌 값이 와도 여기서 터지지 않게
        first = key not in self._reported and len(self._reported) < MAX_REPORTED
        if first:
            self._reported[key] = str(source)[:45]
        return self.mode != 'enforce', first

    @property
    def report_full(self):
        """목록 밖 요청을 더 알리지 않는 상태인지."""
        return len(self._reported) >= MAX_REPORTED

    def inherit(self, old):
        """파일을 다시 읽었을 때: 전에 본 목록 밖 요청 가운데 여전히 목록 밖인 것을 이어받는다.
        앱은 접속할 때만 등록을 요청하므로, 버리면 다시 붙기 전까지 「목록 밖 요청」이 비어 보인다."""
        if self.mode != 'off':
            # list(...) 로 복사해서 돈다 — 그 사이 다른 스레드의 allows() 가 키를 넣으면 dict 를 직접 돌 때 RuntimeError 가 난다
            self._reported = {key: source for key, source in list(old._reported.items())
                              if key[1] not in self.names[key[0]]}

    def unlisted(self):
        """상태 토픽에 싣는 목록 밖 요청 [[종류, 이름, 요청한 쪽 IP], ...] 과 전체 수. 전부는 엔드포인트 로그에 있다."""
        reported = list(self._reported.items())   # 복사 — inherit 와 같은 까닭
        short = [[kind, name, source] for (kind, name), source in reported if len(name) <= MAX_STATUS_NAME]
        return short[-MAX_STATUS:], len(reported)

    def visible(self, topic):
        """토픽 목록 응답에 이 토픽을 넣을지."""
        return (self.mode != 'enforce'
                or topic in self.names['publish'] or topic in self.names['subscribe'])
