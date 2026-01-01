//go:build camoufox
// +build camoufox

package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/playwright-community/playwright-go"
)

type CPFResult struct {
	CPF    string
	Email  string
	Number string
	Error  error
}

func main() {
	// Flags de configuração
	headless := flag.Bool("headless", false, "Executar em modo headless (sem interface gráfica)")
	workers := flag.Int("workers", 3, "Número de instâncias paralelas (workers) - reduzido para evitar problemas")
	delay := flag.Int("delay", 1000, "Delay em milissegundos entre ações (padrão: 1000ms)")
	flag.Parse()

	fmt.Println("=========================================")
	fmt.Println("Scraper do Gov.br com Camoufox - Modo Massa")
	fmt.Println("=========================================")
	fmt.Printf("Modo: %s\n", map[bool]string{true: "Headless", false: "Com interface"}[*headless])
	fmt.Printf("Workers (instâncias paralelas): %d\n", *workers)
	fmt.Printf("Delay entre ações: %dms\n\n", *delay)

	// Procurar arquivo CSV na pasta atual
	csvFile := findCSVFile()
	if csvFile == "" {
		log.Fatal("✗ Arquivo CSV não encontrado. Crie um arquivo 'cpfs.csv' com os CPFs na primeira coluna.")
	}

	fmt.Printf("✓ Arquivo CSV encontrado: %s\n\n", csvFile)

	// Ler CPFs do CSV
	records, err := readCPFsFromCSV(csvFile)
	if err != nil {
		log.Fatalf("Erro ao ler CSV: %v", err)
	}

	if len(records) == 0 {
		log.Fatal("✗ Nenhum CPF encontrado no arquivo CSV")
	}

	// Filtrar apenas CPFs que precisam ser processados
	cpfsToProcess := make([]CSVRecord, 0)
	skipped := 0
	for _, record := range records {
		if record.Skip {
			skipped++
		} else {
			cpfsToProcess = append(cpfsToProcess, record)
		}
	}

	fmt.Printf("✓ %d registro(s) encontrado(s) no arquivo\n", len(records))
	fmt.Printf("  - %d já processado(s) (serão pulados)\n", skipped)
	fmt.Printf("  - %d para processar\n\n", len(cpfsToProcess))

	if len(cpfsToProcess) == 0 {
		fmt.Println("✓ Todos os CPFs já foram processados!")
		return
	}

	// Inicializar Playwright uma vez
	pw, err := playwright.Run()
	if err != nil {
		log.Fatalf("Erro ao iniciar Playwright: %v", err)
	}
	defer pw.Stop()

	// Encontrar Camoufox
	camoufoxPath := findCamoufoxPath()
	if camoufoxPath == "" {
		fmt.Println("\n⚠ Camoufox não encontrado automaticamente.")
		fmt.Println("Caminhos testados:")
		fmt.Printf("  - %s\n", filepath.Join(os.Getenv("LOCALAPPDATA"), "camoufox", "camoufox", "Cache"))
		fmt.Printf("  - %s\n", filepath.Join(os.Getenv("LOCALAPPDATA"), "camoufox", "camoufox"))
		fmt.Println("\nPor favor, defina a variável de ambiente CAMOUFOX_PATH:")
		fmt.Println("  PowerShell: $env:CAMOUFOX_PATH = \"C:\\caminho\\para\\camoufox.exe\"")
		fmt.Println("  CMD: set CAMOUFOX_PATH=C:\\caminho\\para\\camoufox.exe")
		log.Fatal("\n✗ Camoufox não encontrado. Instale o Camoufox ou defina CAMOUFOX_PATH.")
	}

	fmt.Printf("✓ Usando Camoufox em: %s\n\n", camoufoxPath)

	// Inicializar resultados com os que já estão processados
	results := make([]CPFResult, len(records))
	for i, record := range records {
		if record.Skip {
			results[i] = CPFResult{
				CPF:    record.CPF,
				Email:  record.Email,
				Number: record.Number,
				Error:  nil,
			}
		}
	}

	// Processar em paralelo com múltiplas instâncias
	processParallel(cpfsToProcess, results, csvFile, pw, camoufoxPath, *headless, *workers, *delay)

	// Salvar uma última vez para garantir
	fmt.Printf("\n\n=========================================")
	fmt.Println("\nSalvando resultados finais no CSV...")
	fmt.Printf("=========================================\n")
	err = saveResultsToCSV(csvFile, results)
	if err != nil {
		log.Fatalf("Erro ao salvar resultados finais: %v", err)
	}

	fmt.Println("\n✓ Processamento concluído!")
	fmt.Printf("  Total de registros: %d\n", len(records))
	fmt.Printf("  Processados nesta execução: %d\n", len(cpfsToProcess))
	fmt.Printf("  Sucessos: %d\n", countSuccess(results))
	fmt.Printf("  Erros: %d\n", countErrors(results))
	fmt.Println("\nResultados salvos em:", csvFile)
}

func processParallel(cpfsToProcess []CSVRecord, results []CPFResult, csvFile string, pw *playwright.Playwright, camoufoxPath string, headless bool, numWorkers int, delayMs int) {
	var wg sync.WaitGroup
	var mu sync.Mutex

	// Channel para distribuir trabalho
	jobs := make(chan CSVRecord, len(cpfsToProcess))

	// Preencher channel com trabalhos
	for _, record := range cpfsToProcess {
		jobs <- record
	}
	close(jobs)

	// Criar workers
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			for record := range jobs {
				fmt.Printf("\n[Worker %d] =========================================", workerID+1)
				fmt.Printf("\n[Worker %d] Processando CPF: %s\n", workerID+1, record.CPF)
				fmt.Printf("[Worker %d] =========================================\n", workerID+1)

				email, number, err := processCPF(record.CPF, pw, camoufoxPath, headless, delayMs)

				// Proteger escrita nos resultados
				mu.Lock()
				results[record.Index] = CPFResult{
					CPF:    record.CPF,
					Email:  email,
					Number: number,
					Error:  nil,
				}

				// Mostrar resultado
				fmt.Printf("[Worker %d] ✓ Processamento concluído para %s\n", workerID+1, record.CPF)
				if email != "" {
					fmt.Printf("[Worker %d]   Email: %s\n", workerID+1, email)
				} else {
					fmt.Printf("[Worker %d]   Email: (não coletado)\n", workerID+1)
				}
				if number != "" {
					fmt.Printf("[Worker %d]   Número: %s\n", workerID+1, number)
				} else {
					fmt.Printf("[Worker %d]   Número: (não coletado)\n", workerID+1)
				}
				if err != nil {
					fmt.Printf("[Worker %d] ⚠ Aviso: %v\n", workerID+1, err)
				}

				// Salvar no CSV após cada processamento
				saveErr := saveResultsToCSV(csvFile, results)
				if saveErr != nil {
					fmt.Printf("[Worker %d] ⚠ Erro ao salvar CSV: %v\n", workerID+1, saveErr)
				} else {
					fmt.Printf("[Worker %d] ✓ Resultado salvo no CSV\n", workerID+1)
				}
				mu.Unlock()

				// Intervalo entre processamentos (ajustável)
				time.Sleep(time.Duration(delayMs) * time.Millisecond)
			}
		}(w)
	}

	// Aguardar todos os workers terminarem
	wg.Wait()
	fmt.Println("\n✓ Todos os workers concluíram o processamento")
}

func processCPF(cpf string, pw *playwright.Playwright, camoufoxPath string, headless bool, delayMs int) (string, string, error) {
	fmt.Printf("CPF a ser inserido: %s\n\n", cpf)

	// Lançar o navegador Camoufox
	browser, err := pw.Firefox.Launch(playwright.BrowserTypeLaunchOptions{
		ExecutablePath: playwright.String(camoufoxPath),
		Headless:       playwright.Bool(headless),
		Args: []string{
			"--disable-blink-features=AutomationControlled",
			"--disable-dev-shm-usage",
		},
	})
	if err != nil {
		return "", "", fmt.Errorf("erro ao lançar Camoufox: %v", err)
	}
	defer browser.Close()

	// Aguardar um pouco para o navegador inicializar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Fechar todas as páginas abertas automaticamente (se houver)
	contexts := browser.Contexts()
	for _, ctx := range contexts {
		pgs := ctx.Pages()
		for _, p := range pgs {
			p.Close()
		}
		ctx.Close()
	}

	// Criar um novo contexto (aba)
	contextOptions := playwright.BrowserNewContextOptions{
		Viewport: &playwright.Size{
			Width:  1920,
			Height: 1080,
		},
		UserAgent:         playwright.String("Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:120.0) Gecko/20100101 Firefox/120.0"),
		IgnoreHttpsErrors: playwright.Bool(true),
	}

	ctx, err := browser.NewContext(contextOptions)
	if err != nil {
		return "", "", fmt.Errorf("erro ao criar contexto: %v", err)
	}
	defer ctx.Close()

	// Criar uma nova página
	page, err := ctx.NewPage()
	if err != nil {
		return "", "", fmt.Errorf("erro ao criar página: %v", err)
	}

	// Aguardar um pouco antes de navegar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Navegar para a página inicial do gov.br
	fmt.Println("Navegando para https://www.gov.br/pt-br...")
	_, err = page.Goto("https://www.gov.br/pt-br", playwright.PageGotoOptions{
		WaitUntil: playwright.WaitUntilStateDomcontentloaded,
		Timeout:   playwright.Float(20000),
	})
	if err != nil {
		return "", "", fmt.Errorf("erro ao navegar: %v", err)
	}

	// Verificar se a navegação foi bem-sucedida (removido para velocidade)

	// Verificar a URL atual (removido para velocidade)

	// Aguardar a página carregar completamente (removido print para velocidade)

	// Aguardar até que o body esteja presente
	_, err = page.WaitForSelector("body", playwright.PageWaitForSelectorOptions{
		Timeout: playwright.Float(10000),
	})
	if err != nil {
		fmt.Printf("⚠ Aviso ao aguardar body: %v\n", err)
	}

	// Aguardar um pouco mais para garantir que tudo carregou (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Verificar se há múltiplas páginas abertas e fechar extras
	allPages := ctx.Pages()
	if len(allPages) > 1 {
		fmt.Printf("⚠ Encontradas %d páginas abertas. Fechando extras...\n", len(allPages))
		for i, p := range allPages {
			if i > 0 {
				p.Close()
			}
		}
	}

	// Verificar novamente a URL para garantir que estamos na página correta (removido para velocidade)

	// Procurar e clicar no botão de login
	fmt.Println("\nProcurando botão de login...")
	err = findAndClickLoginButton(page, cpf)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar no botão de login: %v", err)
	}

	// Aguardar a página de login carregar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Verificar URL após clicar no botão de login (removido para velocidade)

	// Preencher o CPF
	fmt.Println("Preenchendo CPF...")
	err = fillCPF(page, cpf)
	if err != nil {
		return "", "", fmt.Errorf("erro ao preencher CPF: %v", err)
	}

	// Aguardar um pouco após preencher (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Verificar URL após preencher CPF (removido para velocidade)

	// Clicar em "Continuar"
	fmt.Println("\nProcurando botão 'Continuar'...")
	err = clickContinueButton(page)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar em 'Continuar': %v", err)
	}

	// Aguardar após clicar em Continuar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Verificar URL após clicar em Continuar (removido para velocidade)

	// Clicar em "Esqueci a senha"
	fmt.Println("\nProcurando link 'Esqueci a senha'...")
	err = clickForgotPassword(page)
	if err != nil {
		fmt.Printf("⚠ Aviso: erro ao clicar em 'Esqueci a senha': %v\n", err)
		// Tentar continuar mesmo se não conseguir clicar (pode já estar na página correta)
		time.Sleep(time.Duration(delayMs*2) * time.Millisecond)
	}

	// Aguardar após clicar em Esqueci a senha (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Verificar URL após clicar em Esqueci a senha (removido para velocidade)

	// Clicar em "Recuperar de outra forma"
	fmt.Println("\nProcurando botão 'Recuperar de outra forma'...")
	err = clickRecoverAnotherWay(page)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar em 'Recuperar de outra forma': %v", err)
	}

	// Aguardar após clicar (pode abrir nova aba) - delay maior para nova aba
	time.Sleep(time.Duration(delayMs*2) * time.Millisecond)

	// Verificar se uma nova aba foi aberta e mudar para ela
	fmt.Println("\nVerificando se nova aba foi aberta...")
	newPage, err := waitForNewPage(ctx, page)
	if err != nil {
		fmt.Printf("⚠ Aviso: Nova aba não detectada, usando página atual: %v\n", err)
		// Aguardar um pouco para a página carregar mesmo sem nova aba
		time.Sleep(time.Duration(delayMs*2) * time.Millisecond)
		newPage = page
	} else {
		fmt.Println("✓ Nova aba detectada ou URL mudou, continuando...")
		page = newPage
		// Aguardar a página carregar
		time.Sleep(time.Duration(delayMs) * time.Millisecond)
	}

	// Verificar URL da nova página (removido para velocidade)

	// Clicar no botão "Continuar" na nova aba (primeiro Continuar)
	fmt.Println("\nProcurando botão 'Continuar' na nova aba...")
	err = clickContinueInNewTab(page)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar em 'Continuar' na nova aba: %v", err)
	}

	// Aguardar após clicar em Continuar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Clicar no segundo botão "Recuperar de outra forma" (btnGoToContact)
	fmt.Println("\nProcurando segundo botão 'Recuperar de outra forma' (btnGoToContact)...")
	err = clickRecoverAnotherWayContact(page)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar no segundo 'Recuperar de outra forma': %v", err)
	}

	// Aguardar após clicar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Clicar no segundo botão "Continuar" (formGoToContact)
	fmt.Println("\nProcurando segundo botão 'Continuar' (formGoToContact)...")
	err = clickContinueContact(page)
	if err != nil {
		return "", "", fmt.Errorf("erro ao clicar no segundo 'Continuar': %v", err)
	}

	// Aguardar após clicar em Continuar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Coletar email criptografado
	fmt.Println("\nColetando email criptografado...")
	encryptedEmail, err := collectEncryptedEmail(page, delayMs)
	if err != nil {
		fmt.Printf("⚠ Aviso: Não foi possível coletar email: %v\n", err)
		encryptedEmail = "" // Deixar vazio em vez de retornar erro
	} else {
		fmt.Printf("✓ Email criptografado coletado: %s\n", encryptedEmail)
	}

	// Clicar em "Não tenho acesso a este e-mail"
	fmt.Println("\nProcurando botão 'Não tenho acesso a este e-mail'...")
	err = clickNoEmailAccess(page)
	if err != nil {
		fmt.Printf("⚠ Aviso: Não foi possível clicar em 'Não tenho acesso a este e-mail': %v\n", err)
		// Continuar mesmo se não conseguir clicar
	}

	// Aguardar após clicar (usar delay configurável)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	// Coletar número criptografado
	fmt.Println("\nColetando número criptografado...")
	encryptedNumber, err := collectEncryptedNumber(page, delayMs)
	if err != nil {
		fmt.Printf("⚠ Aviso: Não foi possível coletar número: %v\n", err)
		encryptedNumber = "" // Deixar vazio em vez de retornar erro
	} else {
		fmt.Printf("✓ Número criptografado coletado: %s\n", encryptedNumber)
	}

	// Retornar os dados coletados (mesmo que vazios)
	return encryptedEmail, encryptedNumber, nil
}

func findCSVFile() string {
	// Procurar por arquivos CSV na pasta atual
	files, err := filepath.Glob("*.csv")
	if err != nil {
		return ""
	}

	// Priorizar cpfs.csv, depois qualquer outro CSV
	for _, file := range files {
		if strings.ToLower(file) == "cpfs.csv" {
			return file
		}
	}

	if len(files) > 0 {
		return files[0]
	}

	return ""
}

type CSVRecord struct {
	CPF    string
	Email  string
	Number string
	Index  int
	Skip   bool // Se true, já tem email e número preenchidos
}

func readCPFsFromCSV(filename string) ([]CSVRecord, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) == 0 {
		return nil, fmt.Errorf("arquivo CSV vazio")
	}

	// Encontrar índices das colunas
	header := records[0]
	cpfColIndex := -1
	emailColIndex := -1
	numberColIndex := -1

	for i, col := range header {
		colLower := strings.ToLower(strings.TrimSpace(col))
		// Procurar coluna de CPF (pode ser "Pessoa - CPF", "CPF", etc)
		if cpfColIndex == -1 && (colLower == "cpf" || strings.Contains(colLower, "cpf")) {
			cpfColIndex = i
		}
		// Procurar colunas de email e número
		if emailColIndex == -1 && (colLower == "email" || colLower == "email_criptografado") {
			emailColIndex = i
		}
		if numberColIndex == -1 && (colLower == "numero" || colLower == "número" || colLower == "numero_criptografado") {
			numberColIndex = i
		}
	}

	if cpfColIndex == -1 {
		return nil, fmt.Errorf("coluna de CPF não encontrada no CSV")
	}

	recordsList := make([]CSVRecord, 0)
	for i := 1; i < len(records); i++ {
		record := records[i]
		if len(record) <= cpfColIndex {
			continue
		}

		cpf := strings.TrimSpace(record[cpfColIndex])
		// Remover pontos e traços do CPF
		cpf = strings.ReplaceAll(cpf, ".", "")
		cpf = strings.ReplaceAll(cpf, "-", "")
		cpf = strings.ReplaceAll(cpf, " ", "")

		if cpf == "" {
			continue
		}

		email := ""
		number := ""
		skip := false

		// Verificar se email já está preenchido
		if emailColIndex != -1 && emailColIndex < len(record) {
			email = strings.TrimSpace(record[emailColIndex])
		}

		// Verificar se número já está preenchido
		if numberColIndex != -1 && numberColIndex < len(record) {
			number = strings.TrimSpace(record[numberColIndex])
		}

		// Se ambos estão preenchidos e não são erros, pular
		if email != "" && number != "" &&
			!strings.HasPrefix(email, "ERRO:") &&
			!strings.HasPrefix(number, "ERRO:") {
			skip = true
		}

		recordsList = append(recordsList, CSVRecord{
			CPF:    cpf,
			Email:  email,
			Number: number,
			Index:  i,
			Skip:   skip,
		})
	}

	return recordsList, nil
}

func saveResultsToCSV(filename string, results []CPFResult) error {
	// Ler o arquivo original para manter outras colunas
	file, err := os.Open(filename)
	if err != nil {
		return err
	}

	reader := csv.NewReader(file)
	allRecords, err := reader.ReadAll()
	file.Close()

	if err != nil {
		return err
	}

	if len(allRecords) == 0 {
		return fmt.Errorf("arquivo CSV vazio")
	}

	// Encontrar índices das colunas
	header := allRecords[0]
	cpfColIndex := -1
	emailColIndex := -1
	numberColIndex := -1

	for i, col := range header {
		colLower := strings.ToLower(strings.TrimSpace(col))
		if cpfColIndex == -1 && (colLower == "cpf" || strings.Contains(colLower, "cpf")) {
			cpfColIndex = i
		}
		if emailColIndex == -1 && (colLower == "email" || colLower == "email_criptografado") {
			emailColIndex = i
		}
		if numberColIndex == -1 && (colLower == "numero" || colLower == "número" || colLower == "numero_criptografado") {
			numberColIndex = i
		}
	}

	if cpfColIndex == -1 {
		return fmt.Errorf("coluna de CPF não encontrada")
	}

	// Criar mapa de CPFs para resultados (normalizar CPF removendo pontos e traços)
	resultMap := make(map[string]CPFResult)
	for _, result := range results {
		normalizedCPF := strings.ReplaceAll(result.CPF, ".", "")
		normalizedCPF = strings.ReplaceAll(normalizedCPF, "-", "")
		normalizedCPF = strings.ReplaceAll(normalizedCPF, " ", "")
		resultMap[normalizedCPF] = result
	}

	// Definir colunas B (índice 1) e C (índice 2) para email e número
	emailColIndex = 1  // Coluna B
	numberColIndex = 2 // Coluna C

	// Criar novo header garantindo que tenha pelo menos 3 colunas
	newHeader := make([]string, len(header))
	copy(newHeader, header)

	// Garantir que o header tenha pelo menos 3 colunas (A, B, C)
	if len(newHeader) < 3 {
		// Expandir header para ter pelo menos 3 colunas
		for len(newHeader) < 3 {
			newHeader = append(newHeader, "")
		}
	}

	// Definir nomes das colunas B e C se estiverem vazias ou não forem as corretas
	if emailColIndex < len(newHeader) {
		if newHeader[emailColIndex] == "" || !strings.Contains(strings.ToLower(newHeader[emailColIndex]), "email") {
			newHeader[emailColIndex] = "Email_Criptografado"
		}
	} else {
		// Se o header não tem coluna B, adicionar
		for len(newHeader) <= emailColIndex {
			newHeader = append(newHeader, "")
		}
		newHeader[emailColIndex] = "Email_Criptografado"
	}

	if numberColIndex < len(newHeader) {
		if newHeader[numberColIndex] == "" || !strings.Contains(strings.ToLower(newHeader[numberColIndex]), "numero") {
			newHeader[numberColIndex] = "Numero_Criptografado"
		}
	} else {
		// Se o header não tem coluna C, adicionar
		for len(newHeader) <= numberColIndex {
			newHeader = append(newHeader, "")
		}
		newHeader[numberColIndex] = "Numero_Criptografado"
	}

	// Criar novo arquivo
	newFile, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer newFile.Close()

	writer := csv.NewWriter(newFile)
	defer writer.Flush()

	// Escrever cabeçalho
	writer.Write(newHeader)

	// Escrever dados
	for i := 1; i < len(allRecords); i++ {
		record := allRecords[i]
		if len(record) == 0 {
			continue
		}

		// Normalizar CPF para comparação
		if cpfColIndex >= len(record) {
			writer.Write(record)
			continue
		}

		cpf := strings.TrimSpace(record[cpfColIndex])
		normalizedCPF := strings.ReplaceAll(cpf, ".", "")
		normalizedCPF = strings.ReplaceAll(normalizedCPF, "-", "")
		normalizedCPF = strings.ReplaceAll(normalizedCPF, " ", "")

		result, exists := resultMap[normalizedCPF]

		// Expandir record para ter pelo menos 3 colunas (A, B, C)
		for len(record) < 3 {
			record = append(record, "")
		}

		// Atualizar colunas B (email) e C (número) apenas se o resultado existir
		if exists {
			// Coluna B (índice 1) - Email
			// Sempre salvar o email, mesmo que vazio (não salvar mensagens de erro)
			if emailColIndex < len(record) {
				record[emailColIndex] = result.Email
			} else {
				// Expandir se necessário
				for len(record) <= emailColIndex {
					record = append(record, "")
				}
				record[emailColIndex] = result.Email
			}

			// Coluna C (índice 2) - Número
			// Sempre salvar o número, mesmo que vazio (não salvar mensagens de erro)
			if numberColIndex < len(record) {
				record[numberColIndex] = result.Number
			} else {
				// Expandir se necessário
				for len(record) <= numberColIndex {
					record = append(record, "")
				}
				record[numberColIndex] = result.Number
			}
		}

		writer.Write(record)
	}

	return nil
}

func countSuccess(results []CPFResult) int {
	count := 0
	for _, r := range results {
		if r.Error == nil {
			count++
		}
	}
	return count
}

func countErrors(results []CPFResult) int {
	count := 0
	for _, r := range results {
		if r.Error != nil {
			count++
		}
	}
	return count
}

func findCamoufoxPath() string {
	// Verificar variável de ambiente primeiro
	if envPath := os.Getenv("CAMOUFOX_PATH"); envPath != "" {
		if _, err := os.Stat(envPath); err == nil {
			return envPath
		}
	}

	// Possíveis caminhos onde o Camoufox pode estar instalado
	possiblePaths := []string{
		// Windows - Instalação via pip Python (mais comum)
		filepath.Join(os.Getenv("LOCALAPPDATA"), "camoufox", "camoufox", "Cache", "camoufox.exe"),
		filepath.Join(os.Getenv("LOCALAPPDATA"), "camoufox", "camoufox", "camoufox.exe"),
		filepath.Join(os.Getenv("APPDATA"), "camoufox", "camoufox", "Cache", "camoufox.exe"),
		filepath.Join(os.Getenv("APPDATA"), "camoufox", "camoufox", "camoufox.exe"),
		// Windows - Instalação manual
		"C:\\Program Files\\Camoufox\\camoufox.exe",
		"C:\\Program Files (x86)\\Camoufox\\camoufox.exe",
		filepath.Join(os.Getenv("LOCALAPPDATA"), "Camoufox", "camoufox.exe"),
		filepath.Join(os.Getenv("APPDATA"), "Camoufox", "camoufox.exe"),
		// Linux
		"/usr/bin/camoufox",
		"/usr/local/bin/camoufox",
		filepath.Join(os.Getenv("HOME"), ".local", "bin", "camoufox"),
		filepath.Join(os.Getenv("HOME"), ".cache", "camoufox", "camoufox", "camoufox"),
		// macOS
		"/Applications/Camoufox.app/Contents/MacOS/camoufox",
		filepath.Join(os.Getenv("HOME"), "Applications", "Camoufox.app", "Contents", "MacOS", "camoufox"),
		filepath.Join(os.Getenv("HOME"), "Library", "Caches", "camoufox", "camoufox", "camoufox"),
	}

	for _, path := range possiblePaths {
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}

	return ""
}

func findAndClickLoginButton(page playwright.Page, cpf string) error {
	// Tentar diferentes seletores
	selectors := []string{
		"button.br-sign-in.primary",
		"button[class*='br-sign-in'][class*='primary']",
		"button[class*='svelte-7keokj']",
		"button[class*='br-sign-in']",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(5000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Botão encontrado com seletor: %s\n", selector)
				fmt.Println("✓ Botão de login clicado!")
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const allElements = Array.from(document.querySelectorAll('button, a, span[role="button"], div[role="button"]'));
		const loginButton = allElements.find(el => {
			const classes = el.className || '';
			return classes.includes('br-sign-in') && classes.includes('primary') && el.offsetParent !== null;
		});

		if (loginButton) {
			loginButton.scrollIntoView({ behavior: 'smooth', block: 'center' });
			loginButton.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		fmt.Println("✓ Botão de login clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o botão de login")
}

func fillCPF(page playwright.Page, cpf string) error {
	selectors := []string{
		"input[placeholder*='CPF']",
		"input[name='cpf']",
		"input[id='cpf']",
		"input[name='username']",
		"input[type='text']",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(3000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Fill(cpf)
			if err == nil {
				fmt.Printf("✓ CPF inserido usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Método alternativo via JavaScript
	filled, err := page.Evaluate(fmt.Sprintf(`(cpf) => {
		const inputs = Array.from(document.querySelectorAll('input[type="text"], input[type="email"], input:not([type])'));
		const cpfField = inputs.find(input => {
			const name = (input.name || '').toLowerCase();
			const id = (input.id || '').toLowerCase();
			const placeholder = (input.placeholder || '').toLowerCase();
			return name.includes('cpf') || name.includes('user') || 
			       id.includes('cpf') || id.includes('user') ||
			       placeholder.includes('cpf') || placeholder.includes('usuário');
		}) || inputs.find(input => input.offsetParent !== null);

		if (cpfField) {
			cpfField.scrollIntoView({ behavior: 'smooth', block: 'center' });
			cpfField.focus();
			cpfField.value = '';
			cpfField.value = cpf;
			cpfField.dispatchEvent(new Event('input', { bubbles: true }));
			cpfField.dispatchEvent(new Event('change', { bubbles: true }));
			return true;
		}
		return false;
	}`, cpf))

	if err == nil && filled.(bool) {
		fmt.Println("✓ CPF inserido usando método alternativo")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o campo de CPF")
}

func clickContinueButton(page playwright.Page) error {
	time.Sleep(100 * time.Millisecond)

	selectors := []string{
		"button:has-text('Continuar')",
		"button:has-text('continuar')",
		"button[type='submit']",
		"button.btn-primary",
		"button.primary",
		"a:has-text('Continuar')",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(3000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Botão 'Continuar' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const buttons = Array.from(document.querySelectorAll('button, a, input[type="submit"]'));
		const continueButton = buttons.find(el => {
			const text = (el.textContent || el.value || '').toLowerCase().trim();
			return (text.includes('continuar') || text === 'continuar') && el.offsetParent !== null;
		});

		if (continueButton) {
			continueButton.scrollIntoView({ behavior: 'smooth', block: 'center' });
			continueButton.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Botão 'Continuar' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o botão 'Continuar'")
}

func clickForgotPassword(page playwright.Page) error {
	time.Sleep(100 * time.Millisecond)

	selectors := []string{
		"a[href*='esqueci']",
		"a[href*='senha']",
		"a[href*='recuperar']",
		"button:has-text('esqueci')",
		"a:has-text('esqueci')",
		"a:has-text('Esqueci')",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(3000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Link 'Esqueci a senha' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Procurar o link "esqueci a senha" via JavaScript
	fmt.Println("Tentando encontrar link via JavaScript...")
	clicked, err := page.Evaluate(`() => {
		const allElements = Array.from(document.querySelectorAll('a, button, span[role="button"], div[role="button"]'));
		
		const targetLink = allElements.find(el => {
			const text = (el.textContent || '').toLowerCase().trim();
			const href = (el.href || '').toLowerCase();
			const ariaLabel = (el.getAttribute('aria-label') || '').toLowerCase();
			const title = (el.getAttribute('title') || '').toLowerCase();
			
			return (text.includes('esqueci') || 
			       text.includes('esqueceu') ||
			       text.includes('recuperar senha') ||
			       text.includes('recuperação') ||
			        text.includes('esqueci minha senha') ||
			       href.includes('esqueci') ||
			       href.includes('senha') ||
			        href.includes('recuperar') ||
			        ariaLabel.includes('esqueci') ||
			        ariaLabel.includes('senha') ||
			        title.includes('esqueci') ||
			        title.includes('senha')) &&
			       el.offsetParent !== null;
		});

		if (targetLink) {
			targetLink.scrollIntoView({ behavior: 'smooth', block: 'center' });
			setTimeout(() => {
			targetLink.click();
			}, 300);
			return { found: true, text: targetLink.textContent.trim(), href: targetLink.href || '' };
		}
		
		const allLinks = allElements.filter(el => {
			const text = (el.textContent || '').toLowerCase();
			return text.includes('senha') || text.includes('esqueci') || text.includes('recuperar');
		});
		
		return { 
			found: false, 
			links: allLinks.map(el => ({
				tag: el.tagName,
				text: el.textContent.trim(),
				href: el.href || '',
				visible: el.offsetParent !== null
			}))
		};
	}`)

	if err != nil {
		return fmt.Errorf("erro ao procurar link: %v", err)
	}

	var result map[string]interface{}
	var found bool

	if resultMap, ok := clicked.(map[string]interface{}); ok {
		result = resultMap
		if f, ok := result["found"].(bool); ok {
			found = f
		}
	} else if boolResult, ok := clicked.(bool); ok {
		found = boolResult
		result = make(map[string]interface{})
		result["found"] = boolResult
	} else {
		result = make(map[string]interface{})
		found = false
	}

	if found {
		time.Sleep(200 * time.Millisecond)
		linkText := ""
		if text, ok := result["text"].(string); ok {
			linkText = text
		}
		fmt.Printf("✓ Link 'Esqueci a senha' clicado com sucesso! (Texto: %s)\n", linkText)
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o link 'Esqueci a senha'")
}

func clickRecoverAnotherWay(page playwright.Page) error {
	time.Sleep(200 * time.Millisecond)

	selectors := []string{
		"#btnGoToBanks",
		"input#btnGoToBanks",
		"input[value='Recuperar de outra forma']",
		"input[value*='Recuperar de outra forma']",
		"input.br-button[value*='Recuperar']",
		"input[type='submit'][value*='Recuperar']",
		"button:has-text('Recuperar de outra forma')",
		"a:has-text('Recuperar de outra forma')",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(3000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Botão 'Recuperar de outra forma' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const btnById = document.getElementById('btnGoToBanks');
		if (btnById && btnById.offsetParent !== null) {
			btnById.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnById.click();
			return true;
		}

		const inputs = Array.from(document.querySelectorAll('input[type="submit"]'));
		const btnByValue = inputs.find(el => {
			const value = (el.value || '').toLowerCase().trim();
			return value.includes('recuperar de outra forma') && el.offsetParent !== null;
		});

		if (btnByValue) {
			btnByValue.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnByValue.click();
			return true;
		}

		const buttons = Array.from(document.querySelectorAll('button, a, input'));
		const recoverButton = buttons.find(el => {
			const text = (el.textContent || el.value || '').toLowerCase().trim();
			return (text.includes('recuperar de outra forma') || 
			        text.includes('outra forma')) && el.offsetParent !== null;
		});

		if (recoverButton) {
			recoverButton.scrollIntoView({ behavior: 'smooth', block: 'center' });
			recoverButton.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Botão 'Recuperar de outra forma' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o botão 'Recuperar de outra forma'")
}

func waitForNewPage(ctx playwright.BrowserContext, currentPage playwright.Page) (playwright.Page, error) {
	// Aguardar até 3 segundos por uma nova página (reduzido para evitar travamentos)
	timeout := time.After(3 * time.Second)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	initialPages := ctx.Pages()
	initialCount := len(initialPages)
	currentURL := currentPage.URL()

	for {
		select {
		case <-timeout:
			// Se não encontrou nova aba, verificar se a URL mudou na mesma página
			newURL := currentPage.URL()
			if newURL != currentURL && newURL != "" {
				fmt.Println("⚠ URL mudou na mesma página, continuando...")
				return currentPage, nil
			}
			return nil, fmt.Errorf("timeout aguardando nova aba")
		case <-ticker.C:
			pages := ctx.Pages()
			// Se o número de páginas aumentou, retornar a nova
			if len(pages) > initialCount {
				for _, p := range pages {
					if p != currentPage {
						// Aguardar a página carregar
						_, err := p.WaitForSelector("body", playwright.PageWaitForSelectorOptions{
							Timeout: playwright.Float(3000),
						})
						if err == nil {
							return p, nil
						}
					}
				}
			}
			// Verificar se a URL mudou na página atual
			newURL := currentPage.URL()
			if newURL != currentURL && newURL != "" && newURL != "about:blank" {
				fmt.Println("⚠ URL mudou na mesma página, continuando...")
				return currentPage, nil
			}
		}
	}
}

func clickContinueInNewTab(page playwright.Page) error {
	time.Sleep(200 * time.Millisecond)

	selectors := []string{
		"input[form='formGoToBanks'][value='Continuar']",
		"input[form='formGoToBanks']",
		"input.br-button.primary[value='Continuar']",
		"input[type='submit'][value='Continuar']",
		"input[value='Continuar']",
		"button:has-text('Continuar')",
		"button:has-text('continuar')",
		"button[type='submit']",
		"button.btn-primary",
		"button.primary",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(5000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Botão 'Continuar' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const form = document.getElementById('formGoToBanks');
		if (form) {
			const submitBtn = form.querySelector('input[type="submit"][value="Continuar"]');
			if (submitBtn && submitBtn.offsetParent !== null) {
				submitBtn.scrollIntoView({ behavior: 'smooth', block: 'center' });
				submitBtn.click();
				return true;
			}
		}

		const inputs = Array.from(document.querySelectorAll('input[form="formGoToBanks"]'));
		const btnByForm = inputs.find(el => {
			const value = (el.value || '').trim();
			return value === 'Continuar' && el.offsetParent !== null;
		});

		if (btnByForm) {
			btnByForm.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnByForm.click();
			return true;
		}

		const allInputs = Array.from(document.querySelectorAll('input[type="submit"]'));
		const continueBtn = allInputs.find(el => {
			const value = (el.value || '').toLowerCase().trim();
			return value === 'continuar' && el.offsetParent !== null;
		});

		if (continueBtn) {
			continueBtn.scrollIntoView({ behavior: 'smooth', block: 'center' });
			continueBtn.click();
			return true;
		}

		const buttons = Array.from(document.querySelectorAll('button, a, input'));
		const continueButton = buttons.find(el => {
			const text = (el.textContent || el.value || '').toLowerCase().trim();
			return text === 'continuar' && el.offsetParent !== null;
		});

		if (continueButton) {
			continueButton.scrollIntoView({ behavior: 'smooth', block: 'center' });
			continueButton.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Botão 'Continuar' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o botão 'Continuar' na nova aba")
}

func clickRecoverAnotherWayContact(page playwright.Page) error {
	time.Sleep(200 * time.Millisecond)

	selectors := []string{
		"#btnGoToContact",
		"input#btnGoToContact",
		"input[value='Recuperar de outra forma']",
		"input[value*='Recuperar de outra forma']",
		"input.br-button.secondary[value*='Recuperar']",
		"input[type='button'][value*='Recuperar']",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(5000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Segundo botão 'Recuperar de outra forma' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const btnById = document.getElementById('btnGoToContact');
		if (btnById && btnById.offsetParent !== null) {
			btnById.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnById.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Segundo botão 'Recuperar de outra forma' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o segundo botão 'Recuperar de outra forma'")
}

func clickContinueContact(page playwright.Page) error {
	time.Sleep(200 * time.Millisecond)

	selectors := []string{
		"input[form='formGoToContact'][value='Continuar']",
		"input[form='formGoToContact']",
		"input.br-button.primary[value='Continuar']",
		"input[type='submit'][value='Continuar']",
		"input[value='Continuar']",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(5000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Segundo botão 'Continuar' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const form = document.getElementById('formGoToContact');
		if (form) {
			const submitBtn = form.querySelector('input[type="submit"][value="Continuar"]');
			if (submitBtn && submitBtn.offsetParent !== null) {
				submitBtn.scrollIntoView({ behavior: 'smooth', block: 'center' });
				submitBtn.click();
				return true;
			}
		}

		const inputs = Array.from(document.querySelectorAll('input[form="formGoToContact"]'));
		const btnByForm = inputs.find(el => {
			const value = (el.value || '').trim();
			return value === 'Continuar' && el.offsetParent !== null;
		});

		if (btnByForm) {
			btnByForm.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnByForm.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Segundo botão 'Continuar' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o segundo botão 'Continuar'")
}

func clickNoEmailAccess(page playwright.Page) error {
	time.Sleep(200 * time.Millisecond)

	selectors := []string{
		"input[form='formPhoneContact'][value='Não tenho acesso a este e-mail']",
		"input[form='formPhoneContact']",
		"input.br-button.secondary[value*='Não tenho acesso']",
		"input[value*='Não tenho acesso']",
		"input[value*='não tenho acesso']",
		"button:has-text('Não tenho acesso')",
	}

	for _, selector := range selectors {
		element, err := page.WaitForSelector(selector, playwright.PageWaitForSelectorOptions{
			Timeout: playwright.Float(5000),
		})
		if err == nil && element != nil {
			element.ScrollIntoViewIfNeeded()
			time.Sleep(200 * time.Millisecond)
			err = element.Click()
			if err == nil {
				fmt.Printf("✓ Botão 'Não tenho acesso a este e-mail' clicado usando seletor: %s\n", selector)
				return nil
			}
		}
	}

	// Tentar via JavaScript
	clicked, err := page.Evaluate(`() => {
		const form = document.getElementById('formPhoneContact');
		if (form) {
			const submitBtn = form.querySelector('input[type="submit"]');
			if (submitBtn && submitBtn.offsetParent !== null) {
				submitBtn.scrollIntoView({ behavior: 'smooth', block: 'center' });
				submitBtn.click();
				return true;
			}
		}

		const inputs = Array.from(document.querySelectorAll('input[form="formPhoneContact"]'));
		const btnByForm = inputs.find(el => {
			const value = (el.value || '').toLowerCase();
			return value.includes('não tenho acesso') && el.offsetParent !== null;
		});

		if (btnByForm) {
			btnByForm.scrollIntoView({ behavior: 'smooth', block: 'center' });
			btnByForm.click();
			return true;
		}
		return false;
	}`)

	if err == nil && clicked.(bool) {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("✓ Botão 'Não tenho acesso a este e-mail' clicado via JavaScript!")
		return nil
	}

	return fmt.Errorf("não foi possível encontrar o botão 'Não tenho acesso a este e-mail'")
}

func collectEncryptedEmail(page playwright.Page, delayMs int) (string, error) {
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	email, err := page.Evaluate(`() => {
		// Prioridade 1: Procurar na div wizard-panel-content (estrutura específica)
		const wizardPanel = document.querySelector('div.wizard-panel-content');
		if (wizardPanel) {
			// Procurar em todos os <p><strong> dentro dessa div
			const paragraphs = wizardPanel.querySelectorAll('p');
			for (const p of paragraphs) {
				const strong = p.querySelector('strong');
				if (strong) {
					const text = (strong.textContent || '').trim();
					// Procurar email criptografado (com asteriscos e @)
					if (text.includes('@')) {
						// Padrão: jn*@ou******** (asteriscos antes e depois do @)
						const encryptedMatch = text.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
						if (encryptedMatch) {
							return encryptedMatch[0].trim();
						}
						// Também tentar email normal
						const emailMatch = text.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
						if (emailMatch) {
							return emailMatch[0].trim();
						}
					}
				}
			}
		}

		// Prioridade 2: Procurar em <p><strong> que vem depois do parágrafo com "código de verificação"
		const paragraphs = Array.from(document.querySelectorAll('p'));
		for (let i = 0; i < paragraphs.length; i++) {
			const p = paragraphs[i];
			const text = (p.textContent || '').trim();
			// Se encontrou o parágrafo com "código de verificação"
			if (text.includes('código de verificação') && text.includes('e-mail cadastrado')) {
				// Procurar no próximo parágrafo
				if (i + 1 < paragraphs.length) {
					const nextP = paragraphs[i + 1];
					const strong = nextP.querySelector('strong');
					if (strong) {
						const strongText = (strong.textContent || '').trim();
						if (strongText.includes('@')) {
							// Padrão: jn*@ou********
							const encryptedMatch = strongText.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
							if (encryptedMatch) {
								return encryptedMatch[0].trim();
							}
						}
					}
				}
			}
		}

		// Prioridade 3: Procurar em TODOS os <strong> (mesmo padrão do número)
		const strongElements = Array.from(document.querySelectorAll('strong'));
		for (const strong of strongElements) {
			const text = (strong.textContent || '').trim();
			// Procurar email criptografado (com asteriscos e @)
			if (text.includes('@')) {
				// Padrão: jn*@ou******** (asteriscos antes e depois do @)
				if (text.includes('*')) {
					const encryptedMatch = text.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
					if (encryptedMatch) {
						return encryptedMatch[0].trim();
					}
				}
				// Depois tentar email normal
				const emailMatch = text.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
				if (emailMatch) {
					return emailMatch[0].trim();
				}
			}
		}

		// Prioridade 4: Procurar em <p><strong> (mesmo padrão do número)
		for (const p of paragraphs) {
			const strong = p.querySelector('strong');
			if (strong) {
				const text = (strong.textContent || '').trim();
				// Procurar email criptografado (com asteriscos e @)
				if (text.includes('@')) {
					if (text.includes('*')) {
						// Padrão: jn*@ou********
						const encryptedMatch = text.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
						if (encryptedMatch) {
							return encryptedMatch[0].trim();
						}
					}
					const emailMatch = text.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
					if (emailMatch) {
						return emailMatch[0].trim();
					}
				}
			}
		}

		// Prioridade 5: Procurar parágrafo com "código de verificação" e "e-mail cadastrado"
		const emailParagraph = Array.from(document.querySelectorAll('p')).find(p => {
			const text = p.textContent || '';
			return text.includes('código de verificação') && text.includes('e-mail cadastrado');
		});

		if (emailParagraph) {
			// Procurar no parágrafo e elementos relacionados
			const parent = emailParagraph.parentElement;
			if (parent) {
				const allText = parent.textContent || '';
				// Primeiro tentar email criptografado (com asteriscos)
				// Padrão: jn*@ou********
				const encryptedMatch = allText.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
				if (encryptedMatch) {
					return encryptedMatch[0].trim();
				}
				// Depois tentar email normal
				const emailMatch = allText.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
				if (emailMatch) {
					return emailMatch[0].trim();
				}
			}
			// Procurar no próprio parágrafo
			const pText = emailParagraph.textContent || '';
			// Padrão: jn*@ou********
			const encryptedMatch = pText.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
			if (encryptedMatch) {
				return encryptedMatch[0].trim();
			}
		}

		// Prioridade 6: Procurar em todos os parágrafos (procurar texto completo)
		const allParagraphs = Array.from(document.querySelectorAll('p'));
		for (const p of allParagraphs) {
			const text = (p.textContent || '').trim();
			if (text.includes('@')) {
				// Tentar email criptografado primeiro
				if (text.includes('*')) {
					// Padrão: jn*@ou********
					const encryptedMatch = text.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
					if (encryptedMatch) {
						return encryptedMatch[0].trim();
					}
				}
				// Depois email normal
				const emailMatch = text.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
				if (emailMatch) {
					return emailMatch[0].trim();
				}
			}
		}


		// Prioridade 7: Procurar em outros elementos com seletores específicos
		const selectors = [
			'[data-email]',
			'[data-encrypted-email]',
			'.encrypted-email',
			'[id*="email"]',
			'[class*="email"]',
			'span[class*="email"]',
			'div[class*="email"]',
			'p[class*="email"]'
		];

		for (const selector of selectors) {
			const elements = document.querySelectorAll(selector);
			for (const element of elements) {
				const value = (element.textContent || element.value || 
				             element.getAttribute('data-email') || 
				             element.getAttribute('data-encrypted-email') || '').trim();
				if (value && value.includes('@')) {
					return value;
				}
			}
		}

		// Prioridade 8: Procurar em todos os elementos (busca mais ampla)
		const allElements = Array.from(document.querySelectorAll('*'));
		for (const el of allElements) {
			const text = (el.textContent || '').trim();
			if (text.includes('@')) {
				// Tentar email criptografado primeiro (com asteriscos)
				if (text.includes('*')) {
					// Padrão: jn*@ou********
					const encryptedMatch = text.match(/[a-zA-Z0-9][]+@[a-zA-Z0-9][]+|[a-zA-Z0-9][]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[]+[a-zA-Z0-9._%+-]@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
					if (encryptedMatch) {
						return encryptedMatch[0].trim();
					}
				}
				// Depois email normal (mas só se tiver asteriscos ou for longo)
				if (text.includes('*') || text.length > 20) {
					const emailMatch = text.match(/[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/);
					if (emailMatch) {
						return emailMatch[0].trim();
					}
				}
			}
		}

		return '';
	}`)

	if err != nil {
		return "", fmt.Errorf("erro ao procurar email: %v", err)
	}

	emailStr, ok := email.(string)
	if !ok || emailStr == "" {
		// Tentar extrair de qualquer texto na página usando regex no Go
		html, _ := page.Content()
		if html != "" {
			// Primeiro tentar buscar em <strong> especificamente (mesmo padrão do número)
			// Padrão: jn*@ou******** (asteriscos antes e depois do @)
			reStrong := regexp.MustCompile(`<strong[^>]*>([^<]*[a-zA-Z0-9]*\*+@[a-zA-Z0-9]*\*+[^<]*)</strong>`)
			if match := reStrong.FindStringSubmatch(html); len(match) > 1 {
				emailFound := strings.TrimSpace(match[1])
				fmt.Printf("  ✓ Email encontrado em <strong> via fallback HTML: %s\n", emailFound)
				return emailFound, nil
			}
			// Procurar padrão: jn*@ou******** (letras + asteriscos + @ + letras + asteriscos)
			rePattern := regexp.MustCompile(`[a-zA-Z0-9]+\*+@[a-zA-Z0-9]+\*+`)
			if match := rePattern.FindString(html); match != "" {
				fmt.Printf("  ✓ Email encontrado via padrão específico: %s\n", match)
				return match, nil
			}
			// Procurar padrão de email criptografado em qualquer lugar (com asteriscos e @)
			re := regexp.MustCompile(`\*+[a-zA-Z0-9._%+-]*@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`)
			if match := re.FindString(html); match != "" {
				fmt.Printf("  ✓ Email encontrado via fallback HTML: %s\n", match)
				return match, nil
			}
			// Tentar também buscar qualquer email com @ e asteriscos próximos
			reAlt := regexp.MustCompile(`[a-zA-Z0-9]*\*+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`)
			if match := reAlt.FindString(html); match != "" {
				fmt.Printf("  ✓ Email encontrado via fallback alternativo: %s\n", match)
				return match, nil
			}
		}

		page.Screenshot(playwright.PageScreenshotOptions{
			Path: playwright.String("debug_email.png"),
		})
		return "", fmt.Errorf("email criptografado não encontrado. Screenshot salvo em debug_email.png")
	}

	return emailStr, nil
}

func collectEncryptedNumber(page playwright.Page, delayMs int) (string, error) {
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	number, err := page.Evaluate(`() => {
		// Prioridade 1: Procurar em <p><strong> (padrão mais comum)
		const paragraphs = Array.from(document.querySelectorAll('p'));
		for (const p of paragraphs) {
			const strong = p.querySelector('strong');
			if (strong) {
				const text = (strong.textContent || '').trim();
				// Se tem asteriscos e números, retornar diretamente
				if (text.includes('*') && /\d/.test(text)) {
					return text;
				}
			}
		}

		// Prioridade 2: Procurar em todos os <strong>
		const strongElements = Array.from(document.querySelectorAll('strong'));
		for (const strong of strongElements) {
			const text = (strong.textContent || '').trim();
			// Se tem asteriscos e números, retornar diretamente
			if (text.includes('*') && /\d/.test(text)) {
				// Pular textos como "código de verificação"
				if (!text.toLowerCase().includes('código') && !text.toLowerCase().includes('verificação')) {
					return text;
				}
			}
		}

		// Prioridade 3: Procurar em parágrafos
		for (const p of paragraphs) {
			const text = (p.textContent || '').trim();
			if (text.includes('*') && /\d/.test(text)) {
				// Extrair apenas a parte com asteriscos e números
				const match = text.match(/[]+\d+|\d+[]+|[]+.\d+|\d+.[]+/);
				if (match) {
					return match[0].trim();
				}
			}
		}

		// Prioridade 4: Procurar em outros elementos
		const selectors = [
			'[data-number]',
			'[data-encrypted-number]',
			'[data-phone]',
			'[data-telefone]',
			'.encrypted-number',
			'[id*="number"]',
			'[id*="phone"]',
			'[id*="telefone"]',
			'[class*="number"]',
			'[class*="phone"]',
			'[class*="telefone"]',
			'span[class*="number"]',
			'div[class*="number"]',
			'p[class*="number"]'
		];

		for (const selector of selectors) {
			const elements = document.querySelectorAll(selector);
			for (const element of elements) {
				const value = (element.textContent || element.value || 
				             element.getAttribute('data-number') || 
				             element.getAttribute('data-encrypted-number') ||
				             element.getAttribute('data-phone') || '').trim();
				if (value && value.includes('*') && /\d/.test(value)) {
					return value;
				}
			}
		}

		// Prioridade 5: Procurar em todos os elementos
		const allElements = Array.from(document.querySelectorAll('*'));
		for (const el of allElements) {
			const text = (el.textContent || '').trim();
			if (text.includes('*') && /\d/.test(text)) {
				// Extrair apenas a parte com asteriscos e números
				const match = text.match(/[]+\d+|\d+[]+|[]+.\d+|\d+.[]+/);
				if (match) {
					const matched = match[0].trim();
					// Pular textos muito longos ou que não parecem números
					if (matched.length < 50 && matched.length > 3) {
						return matched;
					}
				}
			}
		}

		// Se não encontrou, retornar debug info
		const allStrong = Array.from(document.querySelectorAll('strong'));
		const allP = Array.from(document.querySelectorAll('p'));
		return JSON.stringify({
			found: false,
			strongCount: allStrong.length,
			paragraphCount: allP.length,
			strongTexts: allStrong.map(s => s.textContent.trim()).filter(t => t.length > 0),
			paragraphTexts: allP.map(p => p.textContent.trim()).filter(t => t.includes('*') || /\d/.test(t)).slice(0, 5)
		});
	}`)

	if err != nil {
		return "", fmt.Errorf("erro ao procurar número: %v", err)
	}

	if numberStr, ok := number.(string); ok {
		// Se retornou um JSON (debug info), significa que não encontrou
		if strings.HasPrefix(numberStr, "{") {
			var debugInfo map[string]interface{}
			if err := json.Unmarshal([]byte(numberStr), &debugInfo); err == nil {
				fmt.Printf("\n⚠ Debug - Informações encontradas:\n")
				fmt.Printf("  Elementos <strong> encontrados: %v\n", debugInfo["strongCount"])
				fmt.Printf("  Parágrafos encontrados: %v\n", debugInfo["paragraphCount"])
				if texts, ok := debugInfo["strongTexts"].([]interface{}); ok && len(texts) > 0 {
					fmt.Printf("  Textos em <strong>:\n")
					for i, text := range texts {
						if i < 5 {
							fmt.Printf("    - %v\n", text)
						}
					}
					// Tentar extrair número dos textos encontrados
					for _, text := range texts {
						textStr := fmt.Sprintf("%v", text)
						if strings.Contains(textStr, "*") {
							// Procurar padrão com asteriscos e números
							re := regexp.MustCompile(`\*+\d+|\d+\*+|\*+.*\d+|\d+.*\*+`)
							if match := re.FindString(textStr); match != "" {
								fmt.Printf("  ✓ Número encontrado no debug: %s\n", match)
								return match, nil
							}
						}
					}
				}
				if texts, ok := debugInfo["paragraphTexts"].([]interface{}); ok && len(texts) > 0 {
					fmt.Printf("  Textos em <p> (com * ou números):\n")
					for i, text := range texts {
						if i < 5 {
							fmt.Printf("    - %v\n", text)
						}
					}
					// Tentar extrair número dos textos encontrados
					for _, text := range texts {
						textStr := fmt.Sprintf("%v", text)
						if strings.Contains(textStr, "*") {
							// Procurar padrão com asteriscos e números
							re := regexp.MustCompile(`\*+\d+|\d+\*+|\*+.*\d+|\d+.*\*+`)
							if match := re.FindString(textStr); match != "" {
								fmt.Printf("  ✓ Número encontrado no debug: %s\n", match)
								return match, nil
							}
						}
					}
				}
			}
		} else if numberStr != "" {
			// Retornar o número encontrado
			return numberStr, nil
		}
	}

	page.Screenshot(playwright.PageScreenshotOptions{
		Path: playwright.String("debug_number.png"),
	})
	return "", fmt.Errorf("número criptografado não encontrado. Screenshot salvo em debug_number.png")
}
