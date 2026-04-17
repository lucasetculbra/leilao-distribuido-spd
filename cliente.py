#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
  CLIENTE DE LEILÃO DISTRIBUÍDO
  Sistemas Paralelos e Distribuídos
=============================================================================

  COMO EXECUTAR:
    python cliente.py

  O cliente pedirá o IP do servidor e seu nome de participante.
  Por padrão, conecta na porta TCP 5000 e escuta UDP na porta aleatória.

  COMO TESTAR COM MÚLTIPLOS CLIENTES NA MESMA REDE:
    1. Inicie o servidor em uma máquina:
         python servidor.py
    2. Em cada terminal/máquina cliente, execute:
         python cliente.py
    3. Informe o IP do servidor (ex: 192.168.1.10 ou localhost se for local).
    4. Informe seu nome de participante (deve ser único).
    5. Use o menu para dar lances, ver status, criar itens ou encerrar.
    6. Notificações de novos lances e encerramento chegam automaticamente via UDP.

  COMANDOS DISPONÍVEIS NO CLIENTE:
    1 - Dar lance          (envia valor ao servidor via TCP)
    2 - Ver status         (consulta estado atual via TCP)
    3 - Criar item         (cadastra item no leilão via TCP - admin)
    4 - Encerrar leilão    (encerra o leilão via TCP - admin)
    5 - Sair               (desconecta do servidor)
=============================================================================
"""

import socket
import threading
import sys
import os

# ======================== CONFIGURAÇÕES ========================
TCP_PORT = 5000         # Porta TCP do servidor
UDP_PORT = 5001         # Porta UDP do servidor (não usada diretamente aqui)
BUFFER_SIZE = 4096      # Tamanho do buffer de recepção
# ===============================================================


class ClienteLeilao:
    """Cliente do leilão distribuído."""

    def __init__(self):
        self.nome = None
        self.servidor_ip = None
        self.socket_tcp = None
        self.socket_udp = None
        self.porta_udp_local = None
        self.rodando = True
        self.conectado = False

    def conectar(self):
        """Estabelece conexão TCP com o servidor e configura socket UDP."""
        # Solicita dados de conexão
        print("\n" + "=" * 50)
        print("   CLIENTE DE LEILÃO DISTRIBUÍDO")
        print("=" * 50)

        self.servidor_ip = input("\nIP do servidor (Enter para localhost): ").strip()
        if not self.servidor_ip:
            self.servidor_ip = "127.0.0.1"

        self.nome = input("Seu nome de participante: ").strip()
        if not self.nome:
            print("[ERRO] Nome não pode ser vazio.")
            return False

        # Cria socket UDP para receber notificações (porta aleatória)
        self.socket_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket_udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket_udp.bind(("0.0.0.0", 0))  # Porta aleatória atribuída pelo SO
        self.porta_udp_local = self.socket_udp.getsockname()[1]
        self.socket_udp.settimeout(1.0)

        # Conecta via TCP ao servidor
        try:
            self.socket_tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket_tcp.settimeout(10.0)
            self.socket_tcp.connect((self.servidor_ip, TCP_PORT))
            print(f"[CONEXÃO] Conectado ao servidor {self.servidor_ip}:{TCP_PORT} via TCP")
            print(f"[CONEXÃO] Escutando notificações UDP na porta {self.porta_udp_local}")
        except ConnectionRefusedError:
            print(f"[ERRO] Não foi possível conectar ao servidor {self.servidor_ip}:{TCP_PORT}")
            print("       Verifique se o servidor está rodando.")
            return False
        except socket.timeout:
            print(f"[ERRO] Timeout ao conectar ao servidor {self.servidor_ip}:{TCP_PORT}")
            return False
        except Exception as e:
            print(f"[ERRO] Falha na conexão: {e}")
            return False

        # Registra-se no servidor (envia nome + porta UDP)
        try:
            msg_registro = f"REGISTRAR|{self.nome}|{self.porta_udp_local}"
            self.socket_tcp.sendall(msg_registro.encode("utf-8"))
            resposta = self.socket_tcp.recv(BUFFER_SIZE).decode("utf-8")
            partes = resposta.split("|", 1)
            if partes[0] == "OK":
                print(f"[SERVIDOR] {partes[1] if len(partes) > 1 else 'Registrado com sucesso'}")
                self.conectado = True
                return True
            else:
                print(f"[ERRO] {partes[1] if len(partes) > 1 else 'Falha no registro'}")
                return False
        except Exception as e:
            print(f"[ERRO] Falha ao registrar: {e}")
            return False

    def enviar_tcp(self, mensagem):
        """Envia mensagem TCP ao servidor e retorna a resposta."""
        try:
            self.socket_tcp.settimeout(10.0)
            self.socket_tcp.sendall(mensagem.encode("utf-8"))
            resposta = self.socket_tcp.recv(BUFFER_SIZE).decode("utf-8")
            return resposta
        except socket.timeout:
            return "ERRO|Timeout na comunicação com o servidor"
        except ConnectionResetError:
            self.conectado = False
            return "ERRO|Conexão perdida com o servidor"
        except Exception as e:
            self.conectado = False
            return f"ERRO|{e}"

    def thread_escutar_udp(self):
        """Thread que escuta notificações UDP do servidor em tempo real."""
        while self.rodando:
            try:
                dados, addr = self.socket_udp.recvfrom(BUFFER_SIZE)
                mensagem = dados.decode("utf-8").strip()
                if not mensagem:
                    continue

                partes = mensagem.split("|")
                tipo = partes[0]

                # Formata e exibe a notificação recebida
                if tipo == "NOVO_LANCE" and len(partes) >= 4:
                    autor = partes[1]
                    valor = partes[2]
                    item = partes[3]
                    print(f"\n  *** NOVO LANCE: {autor} deu R${valor} no item '{item}' ***")
                    self._mostrar_prompt()

                elif tipo == "LEILAO_ENCERRADO" and len(partes) >= 4:
                    vencedor = partes[1]
                    valor = partes[2]
                    item = partes[3]
                    print(f"\n  ========================================")
                    print(f"  *** LEILÃO ENCERRADO! ***")
                    print(f"  Item: {item}")
                    print(f"  Vencedor: {vencedor}")
                    print(f"  Valor final: R${valor}")
                    print(f"  ========================================")
                    self._mostrar_prompt()

                elif tipo == "ITEM_CRIADO" and len(partes) >= 3:
                    item = partes[1]
                    preco = partes[2]
                    print(f"\n  *** NOVO ITEM NO LEILÃO: '{item}' - Preço inicial: R${preco} ***")
                    self._mostrar_prompt()

                elif tipo == "HEARTBEAT" and len(partes) >= 5:
                    # Heartbeat silencioso - mantém conexão ativa
                    # Descomente a linha abaixo para ver os heartbeats:
                    # print(f"\n  [HEARTBEAT] Item: {partes[1]} | Lance: R${partes[2]} | Autor: {partes[3]} | Status: {partes[4]}")
                    pass

                elif tipo == "NOTIFICACAO" and len(partes) >= 2:
                    print(f"\n  [AVISO] {partes[1]}")
                    self._mostrar_prompt()

            except socket.timeout:
                continue  # Normal - volta ao loop
            except OSError:
                break  # Socket foi fechado
            except Exception as e:
                if self.rodando:
                    print(f"\n  [UDP ERRO] {e}")
                break

    def _mostrar_prompt(self):
        """Reexibe o prompt após uma notificação assíncrona."""
        print("\n  Comando (1-Lance  2-Status  3-CriarItem  4-Encerrar  5-Sair): ", end="", flush=True)

    def exibir_status(self, resposta):
        """Formata e exibe o status recebido do servidor."""
        partes = resposta.split("|")
        if partes[0] == "STATUS" and len(partes) >= 5:
            print("\n  ┌─────────────── PAINEL DO LEILÃO ───────────────┐")
            print(f"  │ Item:         {partes[1]:<34}│")
            print(f"  │ Maior lance:  R${partes[2]:<31}│")
            print(f"  │ Autor:        {partes[3]:<34}│")
            print(f"  │ Status:       {partes[4]:<34}│")
            print("  └────────────────────────────────────────────────┘")
        elif partes[0] == "ERRO":
            print(f"  [ERRO] {partes[1] if len(partes) > 1 else 'Erro desconhecido'}")
        else:
            print(f"  [SERVIDOR] {resposta}")

    def menu_interativo(self):
        """Loop principal do menu interativo do cliente."""
        print("\n" + "-" * 50)
        print("  MENU DO LEILÃO")
        print("-" * 50)
        print("  1 - Dar lance")
        print("  2 - Ver status do leilão")
        print("  3 - Criar item no leilão (admin)")
        print("  4 - Encerrar leilão (admin)")
        print("  5 - Sair")
        print("-" * 50)

        while self.rodando and self.conectado:
            try:
                opcao = input("\n  Comando (1-Lance  2-Status  3-CriarItem  4-Encerrar  5-Sair): ").strip()

                if opcao == "1":
                    # Dar lance
                    valor_str = input("  Valor do lance (R$): ").strip()
                    try:
                        valor = float(valor_str)
                        if valor <= 0:
                            print("  [ERRO] Valor deve ser positivo.")
                            continue
                    except ValueError:
                        print("  [ERRO] Valor inválido. Use números (ex: 150.50)")
                        continue
                    resposta = self.enviar_tcp(f"LANCE|{valor}")
                    partes = resposta.split("|", 1)
                    if partes[0] == "OK":
                        print(f"  [OK] {partes[1] if len(partes) > 1 else 'Lance registrado'}")
                    else:
                        print(f"  [ERRO] {partes[1] if len(partes) > 1 else 'Erro ao dar lance'}")

                elif opcao == "2":
                    # Ver status
                    resposta = self.enviar_tcp("STATUS")
                    self.exibir_status(resposta)

                elif opcao == "3":
                    # Criar item (admin)
                    nome_item = input("  Nome do item: ").strip()
                    if not nome_item:
                        print("  [ERRO] Nome do item não pode ser vazio.")
                        continue
                    # Impede uso do caractere separador no nome do item
                    if "|" in nome_item:
                        print("  [ERRO] Nome do item não pode conter '|'.")
                        continue
                    preco_str = input("  Preço inicial (R$): ").strip()
                    try:
                        preco = float(preco_str)
                        if preco < 0:
                            print("  [ERRO] Preço deve ser não-negativo.")
                            continue
                    except ValueError:
                        print("  [ERRO] Preço inválido.")
                        continue
                    resposta = self.enviar_tcp(f"CRIAR_ITEM|{nome_item}|{preco}")
                    partes = resposta.split("|", 1)
                    if partes[0] == "OK":
                        print(f"  [OK] {partes[1] if len(partes) > 1 else 'Item criado'}")
                    else:
                        print(f"  [ERRO] {partes[1] if len(partes) > 1 else 'Erro ao criar item'}")

                elif opcao == "4":
                    # Encerrar leilão (admin)
                    confirma = input("  Confirma encerramento do leilão? (s/n): ").strip().lower()
                    if confirma == "s":
                        resposta = self.enviar_tcp("ENCERRAR")
                        partes = resposta.split("|", 1)
                        if partes[0] == "OK":
                            print(f"  [OK] {partes[1] if len(partes) > 1 else 'Leilão encerrado'}")
                        else:
                            print(f"  [ERRO] {partes[1] if len(partes) > 1 else 'Erro ao encerrar'}")
                    else:
                        print("  Encerramento cancelado.")

                elif opcao == "5":
                    print("  Desconectando...")
                    break

                elif opcao == "":
                    continue

                else:
                    print("  [ERRO] Opção inválida. Use 1, 2, 3, 4 ou 5.")

            except KeyboardInterrupt:
                print("\n  Desconectando...")
                break
            except EOFError:
                break

    def iniciar(self):
        """Ponto de entrada do cliente."""
        if not self.conectar():
            print("\n[CLIENTE] Não foi possível conectar. Encerrando.")
            return

        # Inicia thread para escutar notificações UDP
        t_udp = threading.Thread(target=self.thread_escutar_udp, daemon=True)
        t_udp.start()

        # Solicita status inicial
        resposta = self.enviar_tcp("STATUS")
        self.exibir_status(resposta)

        # Inicia menu interativo
        try:
            self.menu_interativo()
        finally:
            self.rodando = False
            try:
                self.socket_tcp.close()
            except:
                pass
            try:
                self.socket_udp.close()
            except:
                pass
            print("[CLIENTE] Desconectado. Até a próxima!")


if __name__ == "__main__":
    cliente = ClienteLeilao()
    cliente.iniciar()
