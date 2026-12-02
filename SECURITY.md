# Política de segurança / Security policy

## Português

### Como relatar uma vulnerabilidade

Não abra uma issue pública para falhas de segurança. Use o relato privado do GitHub:
**Security → Report a vulnerability** neste repositório. Descreva o que acontece, a versão
(`nibiru-xtreme --version`), o sistema operacional e, se possível, passos ou um arquivo/pacote
que reproduza o problema. Não inclua credenciais reais, segredos de RPC nem URLs com senha.

### O que consideramos vulnerabilidade

- travamento, corrupção de memória ou consumo ilimitado de memória/disco causado por dados
  recebidos da rede ou de arquivos (torrent, magnet, `server.met`, `nodes.dat`, respostas de
  servidores HTTP/FTP/SFTP);
- contornar a validação de TLS, a verificação de fingerprint SSH ou a autenticação do JSON-RPC;
- gravar fora da pasta de destino (travessia de caminho, nomes reservados, links simbólicos);
- vazamento de credenciais, tokens ou do conteúdo de URLs em logs, relatórios ou erros.

O servidor JSON-RPC escuta apenas em loopback IPv4 e deve ser protegido com um segredo
(`--secret-file`). Acesso de outro usuário local à mesma máquina com o segredo conhecido
não é, por si só, uma vulnerabilidade.

### Versões com suporte

Apenas a versão mais recente publicada recebe correções. O projeto está em fase alfa.

### Prazos

Este é um projeto mantido por uma pessoa, em tempo livre. Tentamos confirmar o recebimento
em até 7 dias e avisar quando houver correção publicada; não há prazo garantido.

## English

### Reporting a vulnerability

Please do not open a public issue for security problems. Use GitHub private reporting:
**Security → Report a vulnerability** in this repository. Include what happens, the version
(`nibiru-xtreme --version`), the operating system and, if possible, steps or a file/packet
that reproduces it. Never include real credentials, RPC secrets or URLs containing passwords.

### In scope

- crashes, memory corruption or unbounded memory/disk use triggered by network or file data
  (torrents, magnets, `server.met`, `nodes.dat`, HTTP/FTP/SFTP server responses);
- bypassing TLS validation, SSH fingerprint checks or JSON-RPC authentication;
- writing outside the destination folder (path traversal, reserved names, symlinks);
- leaking credentials, tokens or URL contents in logs, reports or errors.

The JSON-RPC server listens on IPv4 loopback only and should be protected with a secret
(`--secret-file`). Another local user who already knows the secret is not a vulnerability by
itself.

### Supported versions

Only the latest published release gets fixes. The project is alpha software.

### Timeline

One person maintains this project in their spare time. We aim to acknowledge reports within
7 days and to say when a fix is released; there is no guaranteed deadline.

## Dependency review — 2026-12-02 / Revisão de dependências

As revisões upstream fixadas em `Cargo.toml` resolvem as duas pendências anteriores:
- RUSTSEC-2026-0293: o transporte `librqbit-utp` usa `ringbuf` 0.5.3.
- RUSTSEC-2026-0543: a revisão corrigida de `russh-util` remove `chrono` do lockfile do motor.

A auditoria estrita de dependências passou na revisão candidata anterior, sem exceções. A publicação exige `cargo audit --deny warnings` aprovado para o commit exato de main. Isso não é garantia de ausência de vulnerabilidades, inclusive em código novo ou dependências futuras.

The upstream revisions pinned in `Cargo.toml` resolve the previous two findings:
- RUSTSEC-2026-0293: the `librqbit-utp` transport uses `ringbuf` 0.5.3.
- RUSTSEC-2026-0543: the updated `russh-util` revision removes `chrono` from the engine lockfile.

Strict dependency auditing passed on the previous candidate revision without advisory exceptions. Publication requires a passing `cargo audit --deny warnings` on the exact main commit. This is not a guarantee that the code or future dependencies are free of vulnerabilities.
