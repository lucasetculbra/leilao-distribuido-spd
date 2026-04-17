#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
  SERVIDOR DE LEILÃO DISTRIBUÍDO
  Sistemas Paralelos e Distribuídos
=============================================================================

  COMO EXECUTAR:
    python servidor.py

  O servidor iniciará na porta TCP 5000 e UDP 5001.
  Para alterar, edite as constantes HOST/TCP_PORT/UDP_PORT abaixo.

  COMO TESTAR COM MÚLTIPLOS CLIENTES NA MESMA REDE:
    1. Execute este servidor em uma máquina (ou terminal).
    2. Em outros terminais (ou máquinas na mesma rede), execute:
         python cliente.py
    3. No cliente, informe o IP do servidor (ou deixe localhost se for local).
    4. Cada cliente pode enviar lances. Um cliente pode ser o "admin" para
       cadastrar itens e encerrar o leilão.
    5. Todos os clientes recebem notificações em tempo real via UDP.

  PROTOCOLO DE MENSAGENS (TCP):
    Cliente -> Servidor:
      REGISTRAR|nome
      LANCE|valor
      STATUS
      CRIAR_ITEM|nome_item|preco_inicial
      ENCERRAR
    Servidor -> Cliente:
      OK|mensagem
      ERRO|mensagem
      STATUS|item|maior_lance|autor|status

  PROTOCOLO DE NOTIFICAÇÕES (UDP):
    Servidor -> Clientes:
      NOTIFICACAO|mensagem
      NOVO_LANCE|autor|valor|item
      LEILAO_ENCERRADO|vencedor|valor|item
      ITEM_CRIADO|item|preco_inicial
=============================================================================
"""

import socket
import threading
import json
import time
import os
import sys

# ======================== CONFIGURAÇÕES ========================
HOST = "0.0.0.0"       # Escuta em todas as interfaces
TCP_PORT = 5000         # Porta para conexões TCP (operações críticas)
UDP_PORT = 5001         # Porta para notificações UDP (tempo real)
BUFFER_SIZE = 4096      # Tamanho do buffer de recepção
HISTORICO_ARQUIVO = "historico_leilao.json"  # Arquivo de persistência
# ===============================================================


class EstadoLeilao:
    """Classe que mantém o estado compartilhado do leilão com sincronização."""

    def __init__(self):
        self.lock = threading.Lock()  # Lock para sincronização de acesso concorrente
        self.item = None              # Nome do item em leilão
        self.maior_lance = 0.0        # Valor do maior lance atual
        self.autor_maior_lance = None # Nome do autor do maior lance
        self.aberto = False           # Status: True = leilão aberto, False = encerrado
        self.historico = []           # Lista de todos os eventos do leilão
        self.clientes_udp = {}        # {nome: (ip, porta_udp)} para notificações

    def criar_item(self, nome_item, preco_inicial):
        """Cadastra um novo item de leilão. Retorna (sucesso, mensagem)."""
        with self.lock:
            if self.aberto:
                return False, "Já existe um leilão em andamento. Encerre-o primeiro."
            self.item = nome_item
            self.maior_lance = preco_inicial
            self.autor_maior_lance = None
            self.aberto = True
            self.historico.append({
                "evento": "ITEM_CRIADO",
                "item": nome_item,
                "preco_inicial": preco_inicial,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            })
            return True, f"Item '{nome_item}' cadastrado com preço inicial R${preco_inicial:.2f}"

    def registrar_lance(self, autor, valor):
        """Registra um lance. Retorna (sucesso, mensagem)."""
        with self.lock:
            if not self.aberto:
                return False, "Leilão não está aberto."
            if self.item is None:
                return False, "Nenhum item cadastrado no leilão."
            if valor <= self.maior_lance:
                return False, f"Lance deve ser maior que R${self.maior_lance:.2f}"
            # Lance válido: atualiza estado
            lance_anterior = self.maior_lance
            self.maior_lance = valor
            self.autor_maior_lance = autor
            self.historico.append({
                "evento": "LANCE",
                "autor": autor,
                "valor": valor,
                "lance_anterior": lance_anterior,
                "item": self.item,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            })
            return True, f"Lance de R${valor:.2f} por '{autor}' aceito!"

    def encerrar(self):
        """Encerra o leilão. Retorna (sucesso, mensagem, vencedor, valor)."""
        with self.lock:
            if not self.aberto:
                return False, "Leilão já está encerrado.", None, 0
            self.aberto = False
            vencedor = self.autor_maior_lance
            valor = self.maior_lance
            self.historico.append({
                "evento": "ENCERRADO",
                "item": self.item,
                "vencedor": vencedor if vencedor else "Nenhum",
                "valor_final": valor,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            })
            if vencedor:
                msg = f"Leilão encerrado! Vencedor: '{vencedor}' com R${valor:.2f} pelo item '{self.item}'"
            else:
                msg = f"Leilão encerrado! Nenhum lance foi feito para '{self.item}'."
            return True, msg, vencedor, valor

    def obter_status(self):
        """Retorna o status atual do leilão."""
        with self.lock:
            status = "ABERTO" if self.aberto else "ENCERRADO"
            item = self.item if self.item else "Nenhum"
            autor = self.autor_maior_lance if self.autor_maior_lance else "Nenhum"
            return item, self.maior_lance, autor, status

    def registrar_cliente_udp(self, nome, endereco_udp):
        """Registra o endereço UDP de um cliente para notificações."""
        with self.lock:
            self.clientes_udp[nome] = endereco_udp

    def remover_cliente_udp(self, nome):
        """Remove o endereço UDP de um cliente desconectado."""
        with self.lock:
            self.clientes_udp.pop(nome, None)

    def obter_clientes_udp(self):
        """Retorna cópia da lista de clientes UDP."""
        with self.lock:
            return dict(self.clientes_udp)

    def salvar_historico(self):
        """Salva o histórico completo do leilão em arquivo JSON."""
        with self.lock:
            dados = {
                "item": self.item,
                "maior_lance": self.maior_lance,
                "vencedor": self.autor_maior_lance,
                "status": "ABERTO" if self.aberto else "ENCERRADO",
                "historico": self.historico
            }
        try:
            with open(HISTORICO_ARQUIVO, "w", encoding="utf-8") as f:
                json.dump(dados, f, ensure_ascii=False, indent=2)
            print(f"[SERVIDOR] Histórico salvo em '{HISTORICO_ARQUIVO}'")
        except Exception as e:
            print(f"[SERVIDOR] Erro ao salvar histórico: {e}")


class ServidorLeilao:
    """Servidor principal do leilão distribuído."""

    def __init__(self):
        self.estado = EstadoLeilao()
        self.rodando = True
        self.clientes_tcp = {}        # {nome: socket_tcp}
        self.clientes_tcp_lock = threading.Lock()

        # Socket TCP para operações críticas
        self.socket_tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket_tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket_tcp.bind((HOST, TCP_PORT))
        self.socket_tcp.listen(10)
        self.socket_tcp.settimeout(1.0)  # Timeout para permitir encerramento limpo

        # Socket UDP para notificações em tempo real
        self.socket_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket_udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket_udp.bind((HOST, UDP_PORT))

    def notificar_todos_udp(self, mensagem):
        """Envia notificação UDP para todos os clientes registrados."""
        clientes = self.estado.obter_clientes_udp()
        dados = mensagem.encode("utf-8")
        for nome, endereco in clientes.items():
            try:
                self.socket_udp.sendto(dados, endereco)
            except Exception as e:
                print(f"[UDP] Erro ao notificar '{nome}': {e}")

    def tratar_cliente_tcp(self, conn, addr):
        """Thread que trata a conexão TCP de um cliente individual."""
        nome_cliente = None
        try:
            while self.rodando:
                try:
                    dados = conn.recv(BUFFER_SIZE)
                except socket.timeout:
                    continue
                if not dados:
                    break  # Cliente desconectou

                mensagem = dados.decode("utf-8").strip()
                if not mensagem:
                    continue

                partes = mensagem.split("|")
                comando = partes[0].upper()

                # --- REGISTRAR: cliente informa seu nome e porta UDP ---
                if comando == "REGISTRAR" and len(partes) >= 3:
                    nome_cliente = partes[1]
                    try:
                        porta_udp_cliente = int(partes[2])
                    except ValueError:
                        conn.sendall("ERRO|Porta UDP inválida".encode("utf-8"))
                        continue

                    # Registra cliente TCP
                    with self.clientes_tcp_lock:
                        self.clientes_tcp[nome_cliente] = conn

                    # Registra endereço UDP do cliente (ip do TCP + porta UDP informada)
                    endereco_udp = (addr[0], porta_udp_cliente)
                    self.estado.registrar_cliente_udp(nome_cliente, endereco_udp)

                    print(f"[TCP] Cliente '{nome_cliente}' conectado de {addr}, UDP: {endereco_udp}")
                    conn.sendall(f"OK|Bem-vindo ao leilão, {nome_cliente}!".encode("utf-8"))

                # --- LANCE: cliente envia um lance ---
                elif comando == "LANCE" and len(partes) >= 2:
                    if nome_cliente is None:
                        conn.sendall("ERRO|Registre-se primeiro com REGISTRAR|nome|porta_udp".encode("utf-8"))
                        continue
                    try:
                        valor = float(partes[1])
                    except ValueError:
                        conn.sendall("ERRO|Valor de lance inválido".encode("utf-8"))
                        continue

                    sucesso, msg = self.estado.registrar_lance(nome_cliente, valor)
                    if sucesso:
                        conn.sendall(f"OK|{msg}".encode("utf-8"))
                        # Notifica todos via UDP sobre o novo lance
                        item, maior, autor, status = self.estado.obter_status()
                        notif = f"NOVO_LANCE|{nome_cliente}|{valor:.2f}|{item}"
                        self.notificar_todos_udp(notif)
                        print(f"[LANCE] {nome_cliente} deu lance de R${valor:.2f} no item '{item}'")
                    else:
                        conn.sendall(f"ERRO|{msg}".encode("utf-8"))

                # --- STATUS: cliente solicita estado atual ---
                elif comando == "STATUS":
                    item, maior, autor, status = self.estado.obter_status()
                    conn.sendall(f"STATUS|{item}|{maior:.2f}|{autor}|{status}".encode("utf-8"))

                # --- CRIAR_ITEM: cadastra item no leilão (admin) ---
                elif comando == "CRIAR_ITEM" and len(partes) >= 3:
                    nome_item = partes[1]
                    try:
                        preco_inicial = float(partes[2])
                    except ValueError:
                        conn.sendall("ERRO|Preço inicial inválido".encode("utf-8"))
                        continue

                    sucesso, msg = self.estado.criar_item(nome_item, preco_inicial)
                    if sucesso:
                        conn.sendall(f"OK|{msg}".encode("utf-8"))
                        # Notifica todos via UDP
                        notif = f"ITEM_CRIADO|{nome_item}|{preco_inicial:.2f}"
                        self.notificar_todos_udp(notif)
                        print(f"[ITEM] Item '{nome_item}' criado com preço R${preco_inicial:.2f}")
                    else:
                        conn.sendall(f"ERRO|{msg}".encode("utf-8"))

                # --- ENCERRAR: encerra o leilão (admin) ---
                elif comando == "ENCERRAR":
                    sucesso, msg, vencedor, valor = self.estado.encerrar()
                    if sucesso:
                        conn.sendall(f"OK|{msg}".encode("utf-8"))
                        # Notifica todos via UDP
                        item, _, _, _ = self.estado.obter_status()
                        v = vencedor if vencedor else "Nenhum"
                        notif = f"LEILAO_ENCERRADO|{v}|{valor:.2f}|{item}"
                        self.notificar_todos_udp(notif)
                        print(f"[ENCERRAR] {msg}")
                        # Salva histórico em arquivo
                        self.estado.salvar_historico()
                    else:
                        conn.sendall(f"ERRO|{msg}".encode("utf-8"))

                # --- Comando desconhecido ---
                else:
                    conn.sendall("ERRO|Comando desconhecido ou parâmetros insuficientes".encode("utf-8"))

        except ConnectionResetError:
            print(f"[TCP] Cliente '{nome_cliente or addr}' desconectou abruptamente.")
        except Exception as e:
            print(f"[TCP] Erro com cliente '{nome_cliente or addr}': {e}")
        finally:
            # Limpeza ao desconectar
            if nome_cliente:
                with self.clientes_tcp_lock:
                    self.clientes_tcp.pop(nome_cliente, None)
                self.estado.remover_cliente_udp(nome_cliente)
                print(f"[TCP] Cliente '{nome_cliente}' desconectado.")
            try:
                conn.close()
            except:
                pass

    def thread_heartbeat_udp(self):
        """Thread que envia heartbeat periódico via UDP para manter clientes informados."""
        while self.rodando:
            time.sleep(5)  # Heartbeat a cada 5 segundos
            if self.rodando:
                item, maior, autor, status = self.estado.obter_status()
                msg = f"HEARTBEAT|{item}|{maior:.2f}|{autor}|{status}"
                self.notificar_todos_udp(msg)

    def thread_console_admin(self):
        """Thread que permite comandos administrativos pelo console do servidor."""
        print("\n[ADMIN] Comandos disponíveis no console do servidor:")
        print("  criar <item> <preco>  - Cadastra item no leilão")
        print("  encerrar              - Encerra o leilão atual")
        print("  status                - Mostra status do leilão")
        print("  historico             - Salva histórico em arquivo")
        print("  sair                  - Encerra o servidor\n")

        while self.rodando:
            try:
                entrada = input()
                partes = entrada.strip().split()
                if not partes:
                    continue
                cmd = partes[0].lower()

                if cmd == "criar" and len(partes) >= 3:
                    nome_item = partes[1]
                    try:
                        preco = float(partes[2])
                    except ValueError:
                        print("[ADMIN] Preço inválido.")
                        continue
                    sucesso, msg = self.estado.criar_item(nome_item, preco)
                    print(f"[ADMIN] {msg}")
                    if sucesso:
                        notif = f"ITEM_CRIADO|{nome_item}|{preco:.2f}"
                        self.notificar_todos_udp(notif)

                elif cmd == "encerrar":
                    sucesso, msg, vencedor, valor = self.estado.encerrar()
                    print(f"[ADMIN] {msg}")
                    if sucesso:
                        item, _, _, _ = self.estado.obter_status()
                        v = vencedor if vencedor else "Nenhum"
                        notif = f"LEILAO_ENCERRADO|{v}|{valor:.2f}|{item}"
                        self.notificar_todos_udp(notif)
                        self.estado.salvar_historico()

                elif cmd == "status":
                    item, maior, autor, status = self.estado.obter_status()
                    print(f"[STATUS] Item: {item} | Maior lance: R${maior:.2f} | Autor: {autor} | Status: {status}")

                elif cmd == "historico":
                    self.estado.salvar_historico()

                elif cmd == "sair":
                    print("[ADMIN] Encerrando servidor...")
                    self.rodando = False
                    self.estado.salvar_historico()
                    break

                else:
                    print("[ADMIN] Comando não reconhecido.")

            except EOFError:
                break
            except Exception as e:
                print(f"[ADMIN] Erro: {e}")

    def iniciar(self):
        """Inicia o servidor de leilão."""
        print("=" * 60)
        print("   SERVIDOR DE LEILÃO DISTRIBUÍDO")
        print(f"   TCP: {HOST}:{TCP_PORT}  |  UDP: {HOST}:{UDP_PORT}")
        print("=" * 60)

        # Inicia thread de heartbeat UDP
        t_heartbeat = threading.Thread(target=self.thread_heartbeat_udp, daemon=True)
        t_heartbeat.start()

        # Inicia thread de console administrativo
        t_admin = threading.Thread(target=self.thread_console_admin, daemon=True)
        t_admin.start()

        # Loop principal: aceita conexões TCP
        print(f"[SERVIDOR] Aguardando conexões TCP na porta {TCP_PORT}...")
        try:
            while self.rodando:
                try:
                    conn, addr = self.socket_tcp.accept()
                    conn.settimeout(1.0)
                    # Cria thread dedicada para este cliente
                    t_cliente = threading.Thread(
                        target=self.tratar_cliente_tcp,
                        args=(conn, addr),
                        daemon=True
                    )
                    t_cliente.start()
                except socket.timeout:
                    continue  # Volta ao loop para verificar self.rodando
        except KeyboardInterrupt:
            print("\n[SERVIDOR] Interrompido pelo usuário.")
        finally:
            self.rodando = False
            self.estado.salvar_historico()
            self.socket_tcp.close()
            self.socket_udp.close()
            print("[SERVIDOR] Encerrado.")


if __name__ == "__main__":
    servidor = ServidorLeilao()
    servidor.iniciar()
