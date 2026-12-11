"""Estado partilhado do broker: sessões, registos e subscrições.

Todas as estruturas são protegidas pelo mesmo Lock. A classe não faz I/O.
O callback de filtros recebe uma cópia do estado sob o lock, sem fazer I/O.
"""

import threading

from common.seq import SeqTracker
from common.topics import SubscriptionTable, is_valid_filter, is_valid_topic
from protocol import subcontrol as sc


class Session:
    def __init__(self, sid, hello, ip, sock):
        self.sid = sid
        self.role = hello.role
        self.node_id = hello.node_id
        self.ip = ip
        self.udp_addr = (ip, hello.udp_port)
        self.sock = sock
        self.control_lock = threading.Lock()  # serializa respostas e BYE
        self.topics = {}          #topic_id -> (nome, qos)
        self.tracker = SeqTracker()   #publicador: SEQ esperado no troço pub -> broker
        self.sender = None            


class SessionStore:
    def __init__(self):
        self.lock = threading.Lock()
        # Índices separados: sessão para UDP, ID textual para unicidade e dono do tópico.
        self.sessions = {}      
        self.by_id = {}         
        self.topic_owner = {}  
        self.table = SubscriptionTable()
        self.next_sid = 1
        self.on_filters_changed = None

    def _notify_filters_locked(self):
        if self.on_filters_changed is not None:
            self.on_filters_changed(self.table.filters())

    def create(self, hello, ip, sock):
        """Devolve a sessão ou None se o node_id já estiver em uso."""
        with self.lock:
            if hello.node_id in self.by_id:
                return None
            # SESSION é u16 no cabeçalho: nunca reutilizar uma sessão ativa.
            for _ in range(65535):
                sid = self.next_sid
                self.next_sid = sid % 65535 + 1
                if sid not in self.sessions:
                    session = Session(sid, hello, ip, sock)
                    self.sessions[sid] = session
                    self.by_id[hello.node_id] = sid
                    return session
            return None

    def remove(self, session):
        if session is None:
            return
        with self.lock:
            self.remove_locked(session)

    def remove_locked(self, session):
        """Retira apenas a sessão indicada. Requer lock do chamador."""
        if self.sessions.get(session.sid) is not session:
            return False
        del self.sessions[session.sid]
        self.by_id.pop(session.node_id, None)
        # Remover todos os filtros, inclusive quando a ligação TCP termina por EOF.
        self.table.remove_session(session.sid)
        if session.role == sc.ROLE_SUBSCRIBER:
            self._notify_filters_locked()
        for topic, _ in session.topics.values():
            self.topic_owner.pop(topic, None)
        return True

    def register(self, session, msg):
        if msg.qos not in (1, 2):
            return sc.RegisterAck(sc.ST_MALFORMED, 0)
        if not is_valid_topic(msg.topic):
            return sc.RegisterAck(sc.ST_BAD_TOPIC, 0)
        with self.lock:
            if self.sessions.get(session.sid) is not session:
                return sc.RegisterAck(sc.ST_MALFORMED, 0)
            if msg.topic in self.topic_owner and self.topic_owner[msg.topic] != session.sid:
                return sc.RegisterAck(sc.ST_TOPIC_TAKEN, 0)
            # Um TOPIC_ID identifica o par (tópico, QoS), não só o nome.
            # Fluxos iguais podem reutilizá-lo; garantias diferentes não se substituem.
            for tid, registered in session.topics.items():
                if registered == (msg.topic, msg.qos):
                    return sc.RegisterAck(sc.ST_OK, tid)
            tid = len(session.topics) + 1
            if tid > 65535:
                return sc.RegisterAck(sc.ST_MALFORMED, 0)
            session.topics[tid] = (msg.topic, msg.qos)
            self.topic_owner[msg.topic] = session.sid
            return sc.RegisterAck(sc.ST_OK, tid)

    def subscribe(self, session, msg):
        if msg.qos not in (1, 2):
            return sc.SubAck(sc.ST_MALFORMED)
        if not is_valid_filter(msg.filter):
            return sc.SubAck(sc.ST_BAD_TOPIC)
        with self.lock:
            if self.sessions.get(session.sid) is not session:
                return sc.SubAck(sc.ST_MALFORMED)
            self.table.add(session.sid, msg.filter, msg.qos)
            self._notify_filters_locked()
        return sc.SubAck(sc.ST_OK)

    def unsubscribe(self, session, msg):
        if not is_valid_filter(msg.filter):
            return sc.UnsubAck(sc.ST_BAD_TOPIC)
        with self.lock:
            if self.sessions.get(session.sid) is not session:
                return sc.UnsubAck(sc.ST_MALFORMED)
            # Idempotente: cancelar um filtro ausente deixa-o ausente.
            self.table.remove(session.sid, msg.filter)
            self._notify_filters_locked()
        return sc.UnsubAck(sc.ST_OK)

    def publisher(self, msg, addr):
        """Valida sessão, endereço UDP e fluxo. Requer lock do chamador."""
        s = self.sessions.get(msg.session)
        if s is None or s.role != sc.ROLE_PUBLISHER or s.udp_addr != addr:
            return None
        flow = s.topics.get(msg.topic_id)
        return s if flow is not None and flow[1] == msg.qos else None

    def subscriber(self, msg, addr):
        """Valida sessão e endereço UDP. Requer lock do chamador."""
        s = self.sessions.get(msg.session)
        if s and s.role == sc.ROLE_SUBSCRIBER and s.udp_addr == addr:
            return s
        return None

    def interested(self, topic, flow_qos):
        """[(sessão, qos da entrega)], UMA por subscritor. Requer lock adquirido pelo chamador."""
        result = []
        # match já escolheu o maior QoS por sessão; o publicador limita a garantia final.
        for sid, sub_qos in self.table.match(topic).items():
            sub = self.sessions.get(sid)
            if sub is not None and sub.sender is not None:
                result.append((sub, min(sub_qos, flow_qos)))
        return result
