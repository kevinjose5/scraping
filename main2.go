package main

import (
	"context"
	"log"
	"time"

	"github.com/chromedp/chromedp"
)

func main() {
	// 1. Configurar opções para rodar o Chrome com interface (não headless)
	// Se você quiser que o navegador apareça, é essencial remover a opção "headless".
	opts := append(chromedp.DefaultExecAllocatorOptions[:],
		chromedp.Flag("headless", false),   // ESSENCIAL: Abre a interface do navegador
		chromedp.Flag("disable-gpu", true), // Boa prática para evitar problemas de renderização
	)

	// Cria um "alocador" que prepara o ambiente para o Chrome
	allocCtx, cancel := chromedp.NewExecAllocator(context.Background(), opts...)
	defer cancel() // Esta função FECHA o navegador quando o programa sair/crashar.

	// 2. Criar o contexto principal do chromedp
	// Este contexto é usado para interagir com o navegador.
	ctx, cancel := chromedp.NewContext(allocCtx)
	// Não chamamos 'defer cancel()' aqui imediatamente, pois é o 'cancel()' que fecha o navegador.
	// Vamos chamar ele manualmente mais tarde ou deixá-lo para ser chamado pelo defer do allocCtx.

	// 3. Executar a ação de navegação
	urlAlvo := "https://www.google.com"
	log.Printf("Abrindo o navegador e navegando para: %s", urlAlvo)

	err := chromedp.Run(ctx,
		chromedp.Navigate(urlAlvo),
	)
	if err != nil {
		log.Fatalf("Erro ao navegar: %v", err)
	}

	// 4. Manter o programa principal (e o navegador) ativo
	// O navegador FECHA assim que a função main() termina.
	// Usamos um tempo de espera para mantê-lo aberto.

	tempoParaManterAberto := 30 * time.Second
	log.Printf("A tela permanecerá aberta por %s. Pressione Ctrl+C para fechar imediatamente.", tempoParaManterAberto)

	// Aguarda o tempo definido antes de permitir que o 'defer cancel()' do allocCtx feche tudo
	time.Sleep(tempoParaManterAberto)

	// Você também poderia usar um 'select {}' para manter a tela aberta indefinidamente
	/*
		log.Println("A tela permanecerá aberta. Pressione Ctrl+C para fechar.")
		select {} // Bloqueia a execução para sempre, até ser interrompido externamente.
	*/

	log.Println("Tempo esgotado ou Ctrl+C pressionado. Fechando navegador.")
}
