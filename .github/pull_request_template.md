## O que muda / What changes

<!-- Problema e solução em poucas linhas. -->

## Como foi testado / How it was tested

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --locked --all-targets --all-features -- -D warnings`
- [ ] `cargo test --locked --all-targets --all-features`
- [ ] Teste novo que falha sem a correção (quando viável) / new test that fails without the fix

## Checklist

- [ ] Sem `unsafe` no núcleo; sem credenciais em logs ou erros
- [ ] Mudança visível ao usuário registrada em `CHANGELOG.md`
- [ ] Afirmações de desempenho/compatibilidade têm medição e limites descritos
