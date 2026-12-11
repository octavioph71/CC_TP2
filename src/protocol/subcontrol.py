"""
SubControl — plano de controlo, sobre TCP (doc/protocolos.md, secção 1).

Mensagem = TYPE (1 B) · LENGTH (2 B) · corpo (LENGTH B). O TCP é uma stream de bytes:
lê-se o cabeçalho (3 B) e depois exatamente LENGTH bytes (recv_exact).

    HELLO         cliente -> broker   ROLE 1 B · UDP_PORT 2 B · ID str8
    HELLO         broker -> broker    ROLE=3 · UDP_PORT 2 B · CONTROL_PORT 2 B · ID str8
    HELLO_ACK     broker -> cliente   STATUS 1 B · DATA_PORT 2 B · SESSION 2 B
    REGISTER      pub -> broker       QOS 1 B · TOPIC str8
    REGISTER_ACK  broker -> pub       STATUS 1 B · TOPIC_ID 2 B
    SUBSCRIBE     sub -> broker       QOS 1 B · FILTER str8
    SUB_ACK       broker -> sub       STATUS 1 B
    UNSUBSCRIBE   sub -> broker       FILTER str8
    UNSUB_ACK     broker -> sub       STATUS 1 B
    INTEREST_UPDATE broker <-> broker  ACTIVE u8 · FILTER str8
    INTEREST_STATE  broker <-> broker  COMPLETE u8
    ROUTE_BARRIER   broker <-> broker  TOKEN u32
    ROUTE_ACK       broker <-> broker  TOKEN u32
    BYE           qualquer sentido    REASON 1 B  (0 normal · 1 expulso por evict_after · 2 erro de protocolo)

str8 = 1 byte com o comprimento + o texto em UTF-8. Os números multibyte são big-endian.
Os tipos 0x07 e 0x08 identificam UNSUBSCRIBE e UNSUB_ACK.
"""

import socket
import time
from dataclasses import dataclass
from typing import Union

HEADER_SIZE = 3

T_HELLO, T_HELLO_ACK, T_REGISTER, T_REGISTER_ACK = 1, 2, 3, 4
T_SUBSCRIBE, T_SUB_ACK, T_UNSUBSCRIBE, T_UNSUB_ACK, T_BYE = 5, 6, 7, 8, 9

T_INTEREST_UPDATE, T_INTEREST_STATE, T_ROUTE_BARRIER, T_ROUTE_ACK = 0x10, 0x11, 0x12, 0x13

ROLE_PUBLISHER, ROLE_SUBSCRIBER, ROLE_BROKER = 1, 2, 3

ST_OK, ST_ID_IN_USE, ST_MALFORMED, ST_BAD_TOPIC, ST_TOPIC_TAKEN = 0, 2, 3, 4, 5

BYE_NORMAL, BYE_EVICTED, BYE_ERROR = 0, 1, 2


class ProtocolError(Exception):
    """Mensagem malformada (tipo desconhecido, corpo com tamanho errado, UTF-8 inválido)."""


class ConnectionClosed(Exception):
    """O outro lado fechou a ligação, possivelmente a meio de uma mensagem."""


@dataclass(frozen=True)
class Hello:
    role: int
    udp_port: int
    node_id: str
    control_port: int = 0  


@dataclass(frozen=True)
class HelloAck:
    status: int
    data_port: int
    session: int


@dataclass(frozen=True)
class Register:
    qos: int
    topic: str


@dataclass(frozen=True)
class RegisterAck:
    status: int
    topic_id: int


@dataclass(frozen=True)
class Subscribe:
    qos: int
    filter: str


@dataclass(frozen=True)
class SubAck:
    status: int


@dataclass(frozen=True)
class Unsubscribe:
    filter: str


@dataclass(frozen=True)
class UnsubAck:
    status: int


@dataclass(frozen=True)
class Bye:
    reason: int


@dataclass(frozen=True)
class InterestUpdate:
    active: bool
    filter: str


@dataclass(frozen=True)
class InterestState:
    complete: bool


@dataclass(frozen=True)
class RouteBarrier:
    token: int


@dataclass(frozen=True)
class RouteAck:
    token: int


Message = Union[Hello, HelloAck, Register, RegisterAck, Subscribe, SubAck,
                Unsubscribe, UnsubAck, Bye, InterestUpdate, InterestState,
                RouteBarrier, RouteAck]

def _u16(n):
    """Número -> 2 bytes (big-endian)."""
    return n.to_bytes(2, "big")


def _u16_at(data, pos):
    """2 bytes a partir de `pos` -> número."""
    return int.from_bytes(data[pos:pos + 2], "big")


def _str8(text):
    """Texto -> 1 byte de comprimento + UTF-8."""
    data = text.encode("utf-8")
    if len(data) > 255:
        raise ValueError(f"cadeia com mais de 255 bytes: {text[:20]}...")
    return bytes([len(data)]) + data


def _str8_at(body, pos):
    """Lê a str8 que começa em `pos` e ocupa o resto do corpo."""
    if len(body) <= pos:
        raise ProtocolError("corpo curto")
    if len(body) != pos + 1 + body[pos]:
        raise ProtocolError("o comprimento da cadeia não bate com o corpo")
    try:
        return body[pos + 1:].decode("utf-8")
    except UnicodeDecodeError:
        raise ProtocolError("cadeia com UTF-8 inválido") from None

def _expect_len(body, n):
    if len(body) != n:
        raise ProtocolError(f"corpo com {len(body)} B (esperava {n} B)")

def encode(msg):
    if isinstance(msg, Hello):
        msg_type = T_HELLO
        body = bytes([msg.role]) + _u16(msg.udp_port)
        if msg.role == ROLE_BROKER:
            body += _u16(msg.control_port)
        elif msg.control_port:
            raise ValueError("CONTROL_PORT apenas no HELLO de broker")
        body += _str8(msg.node_id)
    elif isinstance(msg, HelloAck):
        msg_type = T_HELLO_ACK
        body = bytes([msg.status]) + _u16(msg.data_port) + _u16(msg.session)
    elif isinstance(msg, Register):
        msg_type = T_REGISTER
        body = bytes([msg.qos]) + _str8(msg.topic)
    elif isinstance(msg, RegisterAck):
        msg_type = T_REGISTER_ACK
        body = bytes([msg.status]) + _u16(msg.topic_id)
    elif isinstance(msg, Subscribe):
        msg_type = T_SUBSCRIBE
        body = bytes([msg.qos]) + _str8(msg.filter)
    elif isinstance(msg, SubAck):
        msg_type = T_SUB_ACK
        body = bytes([msg.status])
    elif isinstance(msg, Unsubscribe):
        msg_type = T_UNSUBSCRIBE
        body = _str8(msg.filter)
    elif isinstance(msg, UnsubAck):
        msg_type = T_UNSUB_ACK
        body = bytes([msg.status])
    elif isinstance(msg, InterestUpdate):
        msg_type = T_INTEREST_UPDATE
        body = bytes([int(msg.active)]) + _str8(msg.filter)
    elif isinstance(msg, InterestState):
        msg_type = T_INTEREST_STATE
        body = bytes([int(msg.complete)])
    elif isinstance(msg, (RouteBarrier, RouteAck)):
        msg_type = T_ROUTE_BARRIER if isinstance(msg, RouteBarrier) else T_ROUTE_ACK
        body = msg.token.to_bytes(4, "big")
    elif isinstance(msg, Bye):
        msg_type = T_BYE
        body = bytes([msg.reason])
    else:
        raise TypeError(f"não é uma mensagem SubControl: {msg!r}")
    # LENGTH mede apenas o corpo: o cabeçalho fixo é sempre de três bytes.
    return bytes([msg_type]) + _u16(len(body)) + body

def decode(msg_type, body):
    """Interpreta o corpo de uma mensagem já delimitada. Só verifica a estrutura."""
    if msg_type == T_HELLO:
        if len(body) < 4:
            raise ProtocolError("HELLO truncado")
        role = body[0]
        if role == ROLE_BROKER:
            node_id = _str8_at(body, 5)
            return Hello(role, _u16_at(body, 1), node_id, _u16_at(body, 3))
        return Hello(role, _u16_at(body, 1), _str8_at(body, 3))
    if msg_type == T_HELLO_ACK:
        _expect_len(body, 5)
        return HelloAck(status=body[0], data_port=_u16_at(body, 1), session=_u16_at(body, 3))
    if msg_type == T_REGISTER:
        topic = _str8_at(body, 1)                       
        return Register(qos=body[0], topic=topic)
    if msg_type == T_REGISTER_ACK:
        _expect_len(body, 3)
        return RegisterAck(status=body[0], topic_id=_u16_at(body, 1))
    if msg_type == T_SUBSCRIBE:
        filtro = _str8_at(body, 1)                      
        return Subscribe(qos=body[0], filter=filtro)
    if msg_type == T_SUB_ACK:
        _expect_len(body, 1)
        return SubAck(status=body[0])
    if msg_type == T_UNSUBSCRIBE:
        return Unsubscribe(_str8_at(body, 0))
    if msg_type == T_UNSUB_ACK:
        _expect_len(body, 1)
        return UnsubAck(body[0])
    if msg_type == T_INTEREST_UPDATE:
        flt = _str8_at(body, 1)
        if body[0] not in (0, 1):
            raise ProtocolError("ACTIVE inválido")
        return InterestUpdate(bool(body[0]), flt)
    if msg_type == T_INTEREST_STATE:
        _expect_len(body, 1)
        if body[0] not in (0, 1):
            raise ProtocolError("COMPLETE inválido")
        return InterestState(bool(body[0]))
    if msg_type in (T_ROUTE_BARRIER, T_ROUTE_ACK):
        _expect_len(body, 4)
        token = int.from_bytes(body, "big")
        if not token:
            raise ProtocolError("TOKEN inválido")
        return RouteBarrier(token) if msg_type == T_ROUTE_BARRIER else RouteAck(token)
    if msg_type == T_BYE:
        _expect_len(body, 1)
        return Bye(reason=body[0])
    raise ProtocolError(f"tipo de mensagem desconhecido: 0x{msg_type:02x}")


def recv_exact(sock, n, deadline=None):
    """Lê exatamente n bytes: um recv() pode devolver menos do que foi pedido."""
    buf = bytearray()
    while len(buf) < n:
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout("prazo da mensagem excedido")
            sock.settimeout(remaining)
        # Pedir apenas o que falta evita consumir bytes da próxima mensagem da stream.
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionClosed(f"EOF ({len(buf)}/{n} B)" if buf else "ligação fechada")
        buf += chunk
    return bytes(buf)


def send_msg(sock, msg):
    sock.sendall(encode(msg))


def recv_msg(sock, deadline=None):
    """Lê uma mensagem completa; o prazo opcional abrange cabeçalho e corpo."""
    header = recv_exact(sock, HEADER_SIZE, deadline)
    length = _u16_at(header, 1)
    body = recv_exact(sock, length, deadline) if length else b""
    return decode(header[0], body)


def extract_messages(buffer):
    """Extrai todas as mensagens completas e conserva o fragmento final."""
    messages = []
    while len(buffer) >= HEADER_SIZE:
        length = _u16_at(buffer, 1)
        end = HEADER_SIZE + length
        # TCP pode fragmentar ou juntar mensagens; conservar o fragmento para o próximo recv.
        if len(buffer) < end:
            break
        messages.append(decode(buffer[0], bytes(buffer[HEADER_SIZE:end])))
        del buffer[:end]
    return messages
