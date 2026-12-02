# Nibiru Xtreme 0.3.2

## Português brasileiro

- Metalink v4/v3 nativo: seleção de arquivos, espelhos HTTP/HTTPS ordenados, failover, checksums do arquivo e por bloco, staging privado e conclusão sem sobrescrita.
- ED2K AICH: recupera blocos danificados com provas verificadas e preserva blocos válidos. Source Exchange SX1/SX2: descoberta de fontes com validação de endereços, versões e hash do arquivo.
- Interoperabilidade independente com aMule: transferências normais e com ofuscação obrigatória, AICH, SX1 v3 com download exclusivamente pela fonte descoberta, e Kad ofuscado. SX2 validado por testes internos.
- Segredo RPC por arquivo ou variável de ambiente; correções de dependências TLS, SSH/SFTP, FTP e criptografia. Revisões upstream corrigem as pendências anteriores de ringbuf e chrono; a publicação exige auditoria estrita do commit de main, sem exceções.
- Builds Windows, Linux e macOS com Rustfmt, Clippy, testes, smoke tests e reutilização de artefatos verificados de main. A publicação coordenada aguarda também a validação completa do ADM com a mesma revisão do motor. A dependência pin-project-lite foi atualizada para 0.2.19 após a retirada da versão anterior do registro.

WebDAV completo e busca/publicação Kad continuam em desenvolvimento. Software alfa; não há garantia universal de desempenho, segurança ou ausência de bugs.

## English

- Native Metalink v4/v3, including file selection, ordered HTTP/HTTPS mirrors, failover, full-file and piece checksums, private staging, and non-overwriting completion.
- ED2K AICH verifies recovery proofs and preserves valid blocks; SX1/SX2 source exchange validates peer addresses, protocol versions and file hashes.
- Independent aMule tests cover plain and mandatory obfuscated transfers, AICH, SX1 v3 downloads using only discovered sources, and obfuscated Kad. SX2 has internal protocol and integration tests.
- RPC secret file/environment loading and dependency fixes. Pinned upstream changes resolve the previous ringbuf and chrono findings; release requires strict auditing of the exact main commit without advisory exceptions.
- Windows, Linux and macOS builds, formatting, Clippy, tests, smoke tests and verified main artifact reuse. Coordinated publication also waits for full ADM validation with the same engine revision. pin-project-lite is updated to 0.2.19 after the previous version was yanked.

Full WebDAV and Kad keyword search/publication remain future work. Alpha software; no universal speed, security or bug-free guarantee.

## 简体中文

- 原生 Metalink v4/v3：文件选择、HTTP/HTTPS 镜像优先级与故障切换、完整文件及分块校验和、私有暂存、不覆盖已有文件。
- ED2K AICH 验证恢复证明并保留正确分块；SX1/SX2 来源交换验证地址、协议版本与文件哈希。
- 真实 aMule 测试涵盖普通及强制混淆传输、AICH、仅使用发现来源的 SX1 v3 下载与混淆 Kad。SX2 通过内部测试。
- RPC 密钥可通过文件或环境变量提供。固定上游修订解决此前 ringbuf 和 chrono 公告；发布前须通过 main 精确提交的严格依赖审计，不忽略公告。
- Windows、Linux、macOS 构建及格式、Clippy、测试、冒烟测试，并复用已验证的 main 构建产物。协调发布还须等待使用相同引擎提交的 ADM 完整验证。pin-project-lite 已更新至 0.2.19，以替代已撤回的版本。

完整 WebDAV 与 Kad 关键词搜索/发布仍是后续工作。软件处于 alpha 阶段，不保证普遍提速、安全或无缺陷。
