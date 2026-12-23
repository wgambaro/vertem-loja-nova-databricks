Orquestração em produção (Databricks Workflows / Jobs)

Em produção, eu não rodaria tudo em um único notebook manual. Eu dividiria o pipeline em um Job no Databricks com tarefas menores e dependentes:

Bronze: ingestão bruta dos arquivos que chegam no Volume.

Silver (dimensões): limpeza e deduplicação de clientes e produtos.

Silver (pedidos): carga inicial do lote 1 e MERGE incremental do lote 2 (já separando registros inválidos na quarentena).

Gold: criação das tabelas finais de negócio.

Qualidade: checagens automáticas (unicidade, nulos e limite da quarentena) antes de finalizar o job.

Agendamento: execução diária logo após o fechamento/exportação dos arquivos na origem, com alerta automático em caso de falha ou quarentena acima do esperado.

Reprocessamento: retries automáticos para falhas passageiras. Se for preciso rodar um lote de novo manualmente, não há risco de duplicar dados porque o MERGE usa updated_at como trava, a quarentena sobrescreve apenas o arquivo reprocessado (replaceWhere por _source_file) e a camada Gold usa overwrite transacional.

Perguntas: 

1. Particionamento, Z-ORDER e Liquid Clustering no silver_pedidos
A diferença está no layout físico e em como o Delta organiza os dados: o particionamento físico divide a tabela em pastas por coluna, o Z-ORDER reordena linhas dentro dos arquivos existentes via OPTIMIZE, e o Liquid Clustering agrupa os dados de forma adaptativa sem depender de partições rígidas.

No silver_pedidos, eu escolheria cada um nestes lugares:

Particionamento físico (order_date mensal): onde o volume é muito alto e existe necessidade de operação por diretório — por exemplo, retenção, expurgo ou bloqueio de partições antigas aceitando o risco de small files e skew.

Z-ORDER (customer_id, order_date): onde a tabela já roda OPTIMIZE na manutenção e os filtros de leitura são estáveis, para aproximar registros relacionados dentro dos mesmos arquivos sem alterar a estrutura de pastas.

Liquid Clustering (order_date, customer_id, status): onde o histórico cresce e os filtros mudam com frequência (BI, auditoria, reprocessamentos), evitando reescritas pesadas de partição.

No tamanho atual do teste (5.112 registros), eu não aplicaria nenhum deles no silver_pedidos para não gerar over-engineering; em produção com escala, iria de Liquid Clustering como padrão.

2. O que é o problema de small files e como resolver em uma tabela Delta
O problema de small files acontece quando uma tabela Delta fica fragmentada em muitos arquivos pequenos (comum em streaming frequente, micro-lotes ou excesso de partições). Em vez de ler poucos blocos grandes, o Spark gasta tempo listando diretórios, abrindo metadados do transaction log e montando planos de execução pesados, o que encarece leitura, escrita e manutenção.

Para resolver em uma tabela Delta, eu combinaria estas ações:

Compactação na escrita: ativar optimized writes e auto-compaction (quando suportado pelo ambiente/runtime) para reduzir a fragmentação já na ingestão.

Manutenção periódica: rodar OPTIMIZE em janelas agendadas nas tabelas mais consultadas, agrupando registros relevantes sem travar o horário de pico.

Controle de paralelismo e lotes: evitar repartition excessivo antes do saveAsTable e agrupar micro-lotes quando a latência permitir.

Limpeza segura: executar VACUUM respeitando o período de retenção para remover arquivos antigos já substituídos após merge ou overwrite.

3. Como usei IA neste teste
Usei IA (Gemini) como apoio para rascunhar, organizar e revisar trechos do notebook em Databricks, mas tratando o resultado como rascunho nunca como verdade absoluta.

Prompts que mais ajudaram:

Pedir revisão célula a célula focada em idempotência, corte de colunas desnecessárias e liberação de memória.

Pedir cenários de dados sujos e formatos mistos para testar se o pipeline aguentava erros propositais sem quebrar.

Pedir comentários linha a linha no código para facilitar a explicação de cada decisão na entrevista técnica.

Pedir revisão das respostas dissertativas e das perguntas da Parte 5 para deixar o texto mais claro e alinhado ao enunciado.

Onde a IA errou e como eu percebi: logo no começo, a sugestão assumia conversões diretas de data/timestamp e gravação simples (append) na quarentena. Quando rodei no modo ANSI do Databricks Serverless, isso quebrou com formatos mistos (como 05/11/2026) e deixava margem para duplicar rejeitados se o lote rodasse de novo. Só peguei isso executando o fluxo de ponta a ponta e com isso, troquei por try_cast, try_to_date e try_to_timestamp, registrei o motivo na quarentena e passei a usar replaceWhere por _source_file (com escape de aspas simples).
