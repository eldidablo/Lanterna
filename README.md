# Lanterna

Jogo de sobrevivência noturno num só ficheiro (`index.html`, HTML5 canvas, sem dependências nem build).

## Jogar localmente
Abre `index.html` no browser.

## Publicar
Site estático: não há passo de build.
- **Vercel:** importar o repositório → Framework "Other" → sem build command → output directory `.`
- **Render:** New → Static Site → build command vazio → publish directory `.`

Nota: o modo cooperativo usa as salas do Claude e só funciona dentro do Claude; fora dele o resto do jogo funciona normalmente (progresso guardado no `localStorage` do browser).
