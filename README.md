# Leilão Distribuído — Sistemas Paralelos e Distribuídos

Sistema de leilão eletrônico em rede, com múltiplos clientes conectados simultaneamente, implementado em Python puro com sockets TCP/UDP e threads.

## Arquitetura

```
┌─────────────┐    TCP (lances, cadastro,    ┌─────────────────┐
│  Cliente 1   │◄──── encerramento, status) ──►│                 │
├─────────────┤                               │   Servidor      │
│  Cliente 2   │◄── UDP (notificações,    ───►│   de Leilão     │
├─────────────┤      heartbeat)               │                 │
│  Cliente N   │◄─────────────────────────────►│  (estado        │
└─────────────┘                               │   sincronizado) │
                                              └─────────────────┘
```

| Protocolo | Uso |
|-----------|-----|
| **TCP** | Conexão, registro, envio de lances, cadastro de item, encerramento, consulta de status |
| **UDP** | Notificações em tempo real (novos lances, encerramento, criação de item, heartbeat) |

## Funcionalidades

### Servidor (`servidor.py`)
- Mantém o estado do leilão com sincronização por lock (thread-safe)
- Aceita múltiplos clientes simultâneos (uma thread por conexão TCP)
- Cadastro de item com preço inicial
- Recebe e valida lances (deve ser maior que o anterior)
- Notifica todos os clientes via UDP sobre novos lances e encerramento
- Envia heartbeat periódico (a cada 5s) via UDP
- Salva histórico completo em `historico_leilao.json` ao encerrar
- Console administrativo integrado no terminal do servidor

### Cliente (`cliente.py`)
- Conecta ao servidor via TCP
- Envia lances e recebe confirmação
- Exibe painel de monitoramento com item, maior lance e status
- Recebe notificações assíncronas via UDP (thread dedicada)
- Menu interativo no terminal

## Como Executar

### Requisitos
- Python 3.7+
- Nenhuma dependência externa

### 1. Iniciar o servidor

```bash
python servidor.py
```

O servidor escuta em todas as interfaces:
- **TCP**: porta 5000
- **UDP**: porta 5001

### 2. Iniciar clientes

Em outros terminais (ou máquinas na rede):

```bash
python cliente.py
```

- Informe o IP do servidor (`localhost` se for na mesma máquina, ou o IP da rede como `192.168.1.50`)
- Informe um nome único de participante

### 3. Usar o leilão

No cliente, use o menu:

| Opção | Ação |
|-------|------|
| 1 | Dar lance |
| 2 | Ver status do leilão |
| 3 | Criar item no leilão |
| 4 | Encerrar leilão |
| 5 | Sair |

No servidor, comandos disponíveis no console:

| Comando | Ação |
|---------|------|
| `criar <item> <preço>` | Cadastra item |
| `encerrar` | Encerra o leilão |
| `status` | Mostra status atual |
| `historico` | Salva histórico em arquivo |
| `sair` | Encerra o servidor |

## Testando com Múltiplos Clientes

### Na mesma máquina
Abra 2+ terminais e execute `python cliente.py` em cada um. Use `localhost` como IP.

### Em rede local
1. No servidor, descubra o IP com `ipconfig` (Windows) ou `ip a` (Linux)
2. Libere as portas 5000/TCP e 5001/UDP no firewall
3. Nos clientes, informe o IP do servidor ao conectar

### Firewall (Windows)
```powershell
New-NetFirewallRule -DisplayName "Leilao TCP" -Direction Inbound -LocalPort 5000 -Protocol TCP -Action Allow
New-NetFirewallRule -DisplayName "Leilao UDP" -Direction Inbound -LocalPort 5001 -Protocol UDP -Action Allow
```

## Protocolo de Mensagens

### TCP (Cliente → Servidor)

| Mensagem | Descrição |
|----------|-----------|
| `REGISTRAR\|nome\|porta_udp` | Registra cliente |
| `LANCE\|valor` | Envia lance |
| `STATUS` | Solicita status |
| `CRIAR_ITEM\|nome\|preco` | Cadastra item |
| `ENCERRAR` | Encerra leilão |

### UDP (Servidor → Clientes)

| Mensagem | Descrição |
|----------|-----------|
| `NOVO_LANCE\|autor\|valor\|item` | Notificação de novo lance |
| `LEILAO_ENCERRADO\|vencedor\|valor\|item` | Notificação de encerramento |
| `ITEM_CRIADO\|item\|preco` | Notificação de novo item |
| `HEARTBEAT\|item\|lance\|autor\|status` | Heartbeat periódico |

## Estrutura do Projeto

```
leilao-distribuido-spd/
├── servidor.py              # Servidor do leilão
├── cliente.py               # Cliente do leilão
├── historico_leilao.json    # Gerado ao encerrar (não versionado)
├── .gitignore
└── README.md
```

## Tecnologias e Conceitos

- **Python** — sockets (`socket`), threads (`threading`), JSON (`json`)
- **TCP** — comunicação confiável para operações críticas
- **UDP** — notificações em tempo real e heartbeat
- **Threads** — concorrência no servidor (1 thread/cliente) e no cliente (escuta UDP)
- **Lock** — sincronização do estado compartilhado do leilão
