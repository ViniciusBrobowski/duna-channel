// check-actions-pinned falha (exit 1) se algum workflow do GitHub Actions usar
// uma Action por tag/branch em vez de hash de commit (regra da seção 4 do
// CLAUDE.md). Rode na raiz do repositório: go run ./scripts/check-actions-pinned
package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Em Go, variáveis de pacote ficam fora das funções. regexp.MustCompile
// "entra em pânico" se o regex for inválido: erro de programação, descoberto
// já na primeira execução.
//
// usesRe pega o valor depois de "uses:" (pode ter "- " na frente, aspas e um
// comentário no fim, como "# v4.1.0").
var usesRe = regexp.MustCompile(`^\s*(?:-\s*)?uses:\s*(\S+)`)

// shaRe: hash de commit completo = 40 caracteres hexadecimais minúsculos.
var shaRe = regexp.MustCompile(`^[0-9a-f]{40}$`)

// checkUses recebe o valor de "uses:" e devolve o problema encontrado, ou ""
// se estiver tudo certo. É uma função pura (sem arquivo, sem print), por isso
// é fácil de testar.
func checkUses(value string) string {
	value = strings.Trim(value, `"'`)

	// Ações locais e imagens docker não têm "@hash" de commit para verificar.
	// (docker:// por digest fica de fora de propósito: ADR futuro.)
	if strings.HasPrefix(value, "./") || strings.HasPrefix(value, "docker://") {
		return ""
	}

	// strings.Cut divide em "antes", "depois" e um bool "achou o @?".
	// Go devolve vários valores de uma função; é o idioma comum.
	_, ref, found := strings.Cut(value, "@")
	if !found {
		return "sem @ref"
	}
	if !shaRe.MatchString(ref) {
		return fmt.Sprintf("ref %q não é hash de commit", ref)
	}
	return ""
}

// checkFile lê um workflow linha a linha e devolve os problemas achados.
// Retorna também um error: em Go, quem pode falhar devolve o erro como último
// valor e quem chama confere com "if err != nil".
func checkFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() // defer: roda quando a função terminar, aconteça o que acontecer

	var problems []string
	scanner := bufio.NewScanner(f)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		m := usesRe.FindStringSubmatch(scanner.Text())
		if m == nil {
			continue // linha sem "uses:"
		}
		if msg := checkUses(m[1]); msg != "" {
			problems = append(problems, fmt.Sprintf("%s:%d: %s (%s)", path, lineNum, msg, m[1]))
		}
	}
	return problems, scanner.Err()
}

func main() {
	var files []string
	for _, pattern := range []string{"*.yml", "*.yaml"} {
		matches, err := filepath.Glob(filepath.Join(".github", "workflows", pattern))
		if err != nil {
			fmt.Fprintln(os.Stderr, "erro ao listar workflows:", err)
			os.Exit(2) // 2 = erro do próprio verificador, diferente de 1 = regra violada
		}
		files = append(files, matches...)
	}

	failed := false
	for _, path := range files {
		problems, err := checkFile(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, "erro ao ler", path+":", err)
			os.Exit(2)
		}
		for _, p := range problems {
			fmt.Println(p) // lista todos os problemas, não só o primeiro
			failed = true
		}
	}

	if failed {
		os.Exit(1)
	}
	fmt.Printf("ok: %d workflow(s) verificados, todas as Actions fixadas por hash\n", len(files))
}
