"""Tests are offline by default, including local HTTP proxies.

A browser-specific test may request allow_local_port(server_port) after binding
its own temporary server. This allows only that exact loopback port in that test.
"""
import socket

import pytest


@pytest.fixture(autouse=True)
def block_outbound_connections(monkeypatch):
    permitted=set()
    original_connect=socket.socket.connect
    original_connect_ex=socket.socket.connect_ex

    def allowed(address):
        return (isinstance(address,tuple) and len(address)>=2
                and address[0] in ('127.0.0.1','::1') and address[1] in permitted)

    def connect(sock,address):
        if not allowed(address):
            raise AssertionError('offline test blocked socket.connect (including proxy/loopback)')
        return original_connect(sock,address)

    def connect_ex(sock,address):
        if not allowed(address):
            raise AssertionError('offline test blocked socket.connect_ex (including proxy/loopback)')
        return original_connect_ex(sock,address)

    monkeypatch.setattr(socket.socket,'connect',connect)
    monkeypatch.setattr(socket.socket,'connect_ex',connect_ex)
    return permitted


@pytest.fixture
def allow_local_port(block_outbound_connections):
    def permit(port):
        if not isinstance(port,int) or not 1 <= port <= 65535 or port == 7890:
            raise ValueError('only the test temporary local server port may be permitted')
        block_outbound_connections.add(port)
    return permit
