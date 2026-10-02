# Quiz — Big Data

Perguntas reunidas do `quiz_1.txt` e dos prints em `quiz_2/`. As respostas foram fechadas com os textos, os slides e a aula *ETL vs. ELT* (Prof. Me. Fahad Kalil, Atitus).

Nos prints do quiz 2, só a pergunta do Debezium aparece com a alternativa marcada. Nas demais, a resposta abaixo é a que o material sustenta.

---

## Quiz 1 — Pipelines

### 1. Qual dos seguintes não é um componente comum de um pipeline de dados?

**Resposta: Visualização de dados.**

Coleta, ingestão, armazenamento, computação e governança compõem o pipeline. Visualização é consumo do dado já entregue.

### 2. O que significa ETL em relação a pipelines de dados?

**Resposta: Extract, Transform, Load.**

O arquivo `quiz_1.txt` registra “Extract, Transform, Road”. Isso não aparece em nenhum outro material. A aula, os slides e os textos definem ETL como **Extract, Transform, Load** (extrair, transformar, carregar).

### 3. Qual é a principal diferença entre pipelines de dados em lote e pipelines de dados de fluxo?

**Resposta: Pipelines de dados em lote processam grandes volumes de dados de uma só vez, enquanto pipelines de dados de fluxo processam dados continuamente em tempo real.**

### 4. No processamento em lote, como o mecanismo trata os dados disponíveis na fonte?

**Resposta: Processa todos os dados atualmente disponíveis na origem no momento do processamento.**

### 5. Qual é uma vantagem do processamento em lote?

**Resposta: Simplicidade na lógica de processamento.**

---

## Quiz 2 — Arquitetura, CDC, mensageria e lakehouse

### 6. Qual das seguintes ferramentas é uma plataforma de CDC de código aberto que transmite alterações para sistemas como o Apache Kafka?

- A) Debezium
- B) AWS Glue
- C) Flink
- D) Amazon Aurora
- E) Power BI

**Resposta: A) Debezium.**

É a única alternativa marcada no print. Glue é integração ETL. Flink processa fluxo. Aurora é banco transacional. Power BI consome dado para relatório.

### 7. Em relação à exclusão de mensagens, qual afirmação é verdadeira sobre o RabbitMQ?

- A) O broker exclui a mensagem da fila assim que recebe uma confirmação (ACK) de que o consumidor a leu.
- B) As mensagens são mantidas indefinidamente, mesmo após o consumo, para permitir auditorias de longo prazo.
- C) As mensagens só podem ser excluídas manualmente pelo administrador do sistema através do console de gerenciamento.
- D) O RabbitMQ nunca exclui mensagens, apenas as move para um tópico chamado “arquivo morto” após 24 horas.

**Resposta: A.**

Depois da leitura, o consumidor envia ACK e o broker apaga a mensagem. Retenção longa depois do consumo é comportamento do Kafka, não do RabbitMQ.

### 8. O que define o conceito de “virtualização de dados”, expresso no Apache Flink usando `TEMPORARY TABLE`?

- A) A criptografia de dados brutos para que eles só existam em um estado “virtual” durante o trânsito.
- B) Uma técnica de ELT onde as transformações são simuladas mas nunca gravadas no banco de dados final.
- C) O uso de uma camada de abstração de software para criar uma visão integrada sem mover fisicamente os dados da origem para o destino.
- D) A conversão obrigatória de todos os dados físicos em hologramas para visualização em 3D.
- E) O processo de criar cópias digitais de servidores físicos para rodar trabalhos de ETL em paralelo.

**Resposta: C.**

Virtualização cria uma visão integrada sem extrair, transformar ou carregar fisicamente os dados.

### 9. Classifique os dados apresentados na imagem (JSON de `jsonplaceholder.typicode.com`, com objetos aninhados de usuário, endereço e empresa).

- A) Dados semiestruturados
- B) Dados estruturados
- C) Dados não estruturados

**Resposta: A) Dados semiestruturados.**

JSON tem campos e aninhamento, mas não é uma tabela relacional de esquema rígido. O print seguinte (`11.27.02`) é só o zoom dessa mesma imagem.

### 10. Qual componente do RabbitMQ é responsável por conectar uma “central” (exchange) a uma “fila” específica?

- A) Partição (Partition)
- B) ZooKeeper
- C) Vinculação (Binding)
- D) Chave de Registro (Registry Key)

**Resposta: C) Vinculação (Binding).**

A exchange recebe a mensagem. O binding é o caminho até a fila, guiado pela routing key. Partição e ZooKeeper são peças do Kafka.

### 11. Por que o Apache Kafka é considerado mais adequado que o RabbitMQ para o processamento de Big Data em tempo real com alto throughput?

- A) Porque o Kafka não utiliza protocolos de rede, enviando dados através de conexões físicas diretas entre servidores.
- B) Porque o Kafka suporta uma variedade maior de linguagens de programação legadas, como PHP e Swift, em comparação ao RabbitMQ.
- C) Pelo fato de o Kafka ser capaz de apagar mensagens instantaneamente antes mesmo de serem lidas, reduzindo a carga do sistema.
- D) Devido ao uso de E/S de disco sequencial, que permite a troca de milhões de mensagens por segundo de forma eficiente.

**Resposta: D.**

E/S sequencial acessa blocos adjacentes e sustenta milhões de mensagens por segundo. PHP e Swift estão do lado do RabbitMQ. O Kafka não apaga a mensagem antes da leitura. Ele a retém no log.

### 12. Como o Apache Kafka e o RabbitMQ diferem fundamentalmente em seu modelo de consumo de mensagens?

- A) Ambos utilizam exclusivamente o modelo “push”, mas o Kafka exige que o produtor monitore a chegada de cada mensagem individualmente.
- B) O RabbitMQ armazena as mensagens permanentemente após o consumo, enquanto o Kafka as exclui assim que o consumidor envia uma confirmação.
- C) O RabbitMQ utiliza um modelo “push” para enviar mensagens aos consumidores, enquanto o Kafka utiliza um modelo “pull”, onde os consumidores buscam os dados.
- D) O Kafka envia mensagens apenas quando o consumidor confirma que está pronto, enquanto o RabbitMQ transmite dados continuamente sem interrupção.

**Resposta: C.**

RabbitMQ empurra e acompanha a entrega. Kafka publica no tópico e o consumidor puxa, guardando o offset. A alternativa B inverte os dois produtos.

### 13. Qual é a principal inovação da arquitetura Data Lakehouse em relação ao modelo tradicional de duas camadas (Data Lake e Data Warehouse separados)?

- A) A substituição completa do armazenamento em nuvem por servidores locais para garantir maior segurança física dos dados brutos.
- B) A eliminação total da camada de metadados, permitindo que as ferramentas de BI acessem arquivos brutos sem qualquer tipo de esquema.
- C) O foco exclusivo em dados estruturados, eliminando a capacidade de armazenar dados semiestruturados ou não estruturados.
- D) A unificação em uma plataforma única que oferece o baixo custo dos data lakes com o desempenho e a governança dos data warehouses.

**Resposta: D.**

A arquitetura de duas camadas duplica dado, ETL e custo. O lakehouse guarda o bruto em objeto barato e coloca ACID, esquema e governança por cima, para BI e ML no mesmo lugar.

### 14. No PyFlink, qual o comportamento esperado ao transformar uma tabela insert-only em um DataStream usando `to_data_stream`?

- A) O Flink criará automaticamente uma tabela secundária no MySQL.
- B) O tipo de dado de todas as colunas será convertido obrigatoriamente para STRING.
- C) Cada linha da tabela será convertida em um objeto do tipo `Row` no fluxo de dados.
- D) O job será interrompido pois tabelas insert-only não são suportadas.
- E) As mensagens serão duplicadas para garantir que não se percam.

**Resposta: C.**

`to_data_stream` em tabela insert-only emite um `Row` por linha. Tabela insert-only é justamente o caso suportado por essa conversão.

### 15. Qual é a diferença entre carga incremental em lote (batch) e carga incremental em fluxo (streaming)?

- A) A carga incremental em fluxo não permite a realização de transformações nos dados.
- B) O lote coleta mudanças periodicamente e as sincroniza de uma vez, enquanto o fluxo envia mudanças continuamente à medida que ocorrem.
- C) O lote é usado apenas para dados não estruturados, enquanto o fluxo serve apenas para tabelas relacionais.
- D) A carga em fluxo exige que o banco de dados de destino seja desligado durante a sincronização.
- E) O processamento em lote é sempre mais rápido que o processamento em fluxo devido à paralelização.

**Resposta: B.**

No incremental em lote, as mudanças se acumulam e sincronizam num intervalo. No incremental em fluxo, cada mudança segue pelo pipeline. Quem pede que origem e destino fiquem parados durante a sincronização é o lote, não o fluxo.

### 16. Qual comando SQL é comumente utilizado no PyFlink para definir um processamento contínuo da fonte para o destino na Table API?

- A) `DROP TABLE IF EXISTS target_table`
- B) `SELECT * FROM source_table`
- C) `INSERT INTO sink_table SELECT * FROM source_table`
- D) `UPDATE sink_table SET val = 1`
- E) `CREATE VIEW source_view AS SELECT * FROM source_table`

**Resposta: C.**

O `INSERT INTO ... SELECT` é o statement contínuo que liga a fonte ao sink. Um `SELECT` isolado não grava no destino.

### 17. Para qual caso de uso abaixo é recomendado utilizar Apache Kafka?

- A) Agregação de dados
- B) Transformação de dados
- C) Fluxo de dados (streaming)
- D) Particionamento de dados

**Resposta: C) Fluxo de dados (streaming).**

O material recomenda Kafka para reprocessar evento, agregar log e, principalmente, processar streaming em tempo real com latência muito baixa. Partição é mecanismo interno, não o caso de uso.

### 18. No processo de transformação de dados, o que ocorre durante a “deduplicação”?

- A) A redução de um grande conjunto de valores em uma métrica resumida, como o valor vitalício do cliente.
- B) A proteção de informações sensíveis através de algoritmos de criptografia.
- C) A conversão de unidades de medida, como transformar quilogramas em libras.
- D) O mapeamento de valores de texto para códigos curtos, como “Parent” para “P”.
- E) A identificação e remoção de registros repetidos para garantir que cada entrada no destino seja única.

**Resposta: E.**

Deduplicação remove registro repetido. A alternativa A é resumo. B é encriptação. C é revisão de formato. D é limpeza.

### 19. Verdadeiro ou falso: um Data Lakehouse exige que os dados sejam movidos para um sistema proprietário separado para que ferramentas de BI possam realizar consultas SQL de alto desempenho.

- A) Verdadeiro
- B) Falso

**Resposta: B) Falso.**

O lakehouse consulta o próprio lake (Delta Lake, Iceberg e formatos abertos) com a camada de metadados. A motivação da arquitetura é não precisar de um segundo sistema só para o BI.

### 20. Sobre o método de CDC baseado em carimbo de data/hora (timestamp), qual é o desafio comumente citado na implementação?

- A) A precisão depende da sincronização consistente dos relógios do sistema e de atualizações confiáveis da coluna de tempo.
- B) O método só funciona se a tabela de origem for apagada e recriada a cada ciclo de extração.
- C) A técnica é incapaz de identificar registros que foram atualizados, focando apenas em novas inserções.
- D) Ele exige acesso exclusivo aos logs binários do banco de dados, o que gera vulnerabilidades.
- E) Ele impede a realização de qualquer consulta de leitura enquanto a verificação de data está em curso.

**Resposta: A.**

O método lê uma coluna de auditoria. Se o relógio divergir ou a coluna não for atualizada, a mudança passa batida. O texto do curso acrescenta outro limite que não está nas alternativas: **não captura exclusão física**. A alternativa C está errada, porque atualização é justamente o que a coluna de tempo detecta, desde que ela mude.

### 21. No contexto do Apache Kafka, o que é um “rastreador de posição” (offset)?

- A) Um contador que indica a última mensagem lida pelo consumidor em uma partição, permitindo que ele retome de onde parou.
- B) Um sensor de hardware que detecta falhas físicas nos discos onde o cluster Kafka está instalado.
- C) Um protocolo de segurança que criptografa o cabeçalho das mensagens transmitidas via TCP.
- D) Uma ferramenta que move mensagens de alta prioridade para o início da fila de processamento.

**Resposta: A.**

O consumidor incrementa o offset depois de cada leitura. Kafka não tem fila de prioridade.

### 22. A Big Data é definida como a análise e interpretação de grandes volumes de dados, que contém também uma grande variedade de formatação e tem como característica um conjunto de 5 Vs, que são:

- A) volume, velocidade, variedade, veracidade e valor.
- B) venda, viabilidade, verdade, volume e venda.
- C) velocidade, veracidade, volume, variedade e verdade.
- D) valor, volume, veracidade, variedade e vida.
- E) viabilidade, verdade, volume, valor e várzea.

**Resposta: A.**

### 23. Na fase de transformação de dados, o que caracteriza a técnica de “derivação”?

- A) A união de dados de diferentes fontes em um único registro no sistema de destino.
- B) O mapeamento de campos vazios para um valor padrão, como o número 0.
- C) A aplicação de regras de negócios para calcular novos valores a partir de dados existentes, como subtrair despesas da receita.
- D) A remoção de registros duplicados para garantir a unicidade no data warehouse.
- E) A divisão de um campo composto, como um nome completo, em várias colunas distintas.

**Resposta: C.**

Derivação calcula um valor novo. A é junção. B é limpeza. D é deduplicação. E é separação.

### 24. Como o ELT aborda a segurança e a conformidade com regulamentos de dados como a LGPD?

- A) Ele automatiza a criptografia de dados no dispositivo de origem, impedindo que o warehouse visualize o conteúdo.
- B) Ele exige que desenvolvedores criem soluções personalizadas de mascaramento em servidores intermediários de terceiros.
- C) O ELT é inerentemente menos seguro que o ETL por carregar dados brutos sem qualquer filtro prévio.
- D) Ele remove obrigatoriamente todas as informações de identificação pessoal (PII) antes mesmo da extração.
- E) Ao carregar dados no warehouse, ele permite usar recursos integrados de controle de acesso granular e autenticação multifatorial do próprio banco.

**Resposta: E.**

O mascaramento feito à mão num servidor intermediário descreve o ETL. No ELT, o controle mora no warehouse de destino. O bruto fica armazenado, então o controle de acesso precisa ser forte. Isso não torna o ELT “menos seguro por definição”.

### 25. O método de CDC baseado em consulta/sondagem (query-based/polling) é mais adequado em qual situação?

- A) Para capturar exclusões físicas de registros sem a necessidade de tabelas de auditoria auxiliares.
- B) Quando o acesso aos logs de transação ou a criação de acionadores não é permitido no banco de dados de origem.
- C) Quando se deseja evitar qualquer consulta SQL adicional no banco de dados para economizar CPU.
- D) Em sistemas de altíssimo volume de transações onde a latência deve ser de milissegundos.
- E) Quando a sincronização dos relógios entre os servidores é garantidamente instável.

**Resposta: B.**

Polling existe porque log e trigger nem sempre estão liberados. Ele faz consulta extra, então não economiza CPU e não é o caminho de latência em milissegundos. Alto volume com pouca interrupção pede CDC baseado em log.

### 26. O formato de arquivo Parquet é muito utilizado em aplicações que envolvam dados massivos. Qual a forma de armazenamento utilizada no Parquet?

- A) Por disco (disk format)
- B) Por registro (raw format)
- C) Colunar (columnar data format)
- D) Disco sólido (solid disk)

**Resposta: C) Colunar.**

O dado é gravado por coluna, não por linha. Isso reduz leitura e armazenamento quando a consulta usa poucas colunas.

### 27. Dentre os desafios do CDC, como problemas de integridade de dados podem surgir?

- A) Pelo fato de o CDC duplicar automaticamente cada registro dez vezes para garantir que ele chegue ao destino.
- B) Porque o CDC apaga os registros da origem assim que eles são capturados com sucesso.
- C) Devido à necessidade de usar apenas ferramentas de código aberto que não possuem suporte técnico.
- D) Pela impossibilidade de realizar transformações de limpeza em dados capturados via logs.
- E) Através de interrupções na rede, transações atrasadas ou falhas no sistema que criam discrepâncias entre origem e destino.

**Resposta: E.**

CDC não apaga a origem e não multiplica o registro de propósito. A divergência nasce de falha de rede, atraso ou queda no meio da replicação.

### 28. Qual é a principal desvantagem do método de extração total (full extraction) em processos de ETL?

- A) A necessidade de logs de transação detalhados para reconstruir o estado dos dados.
- B) A incapacidade de detectar novos registros inseridos desde a última extração.
- C) A dependência obrigatória de notificações de atualização em tempo real enviadas pela origem.
- D) O alto volume de transferência de dados, o que torna o processo recomendado apenas para tabelas pequenas.
- E) A complexidade extrema na lógica de filtragem de dados no sistema de origem.

**Resposta: D.**

Extração completa relê tudo porque a origem não informa o que mudou. O volume transferido é grande, então o método fica para tabela pequena. Ela detecta registro novo justamente porque traz a tabela inteira.

### 29. Por que o ELT é considerado mais rápido que o ETL tradicional para grandes volumes de dados?

- A) O ELT ignora completamente a fase de limpeza de dados para acelerar a entrega.
- B) O ELT só funciona com bancos de dados locais, que possuem latência menor que a nuvem.
- C) O ETL requer que os dados sejam validados manualmente por analistas antes da carga.
- D) O ELT utiliza compressão de dados na origem que o ETL não consegue suportar.
- E) O ELT carrega os dados diretamente e utiliza o processamento paralelo dos data warehouses modernos para transformar os dados.

**Resposta: E.**

O ETL transforma num servidor intermediário antes de carregar, e esse passo escala mal. O ELT joga o bruto no destino e transforma em paralelo, com o compute do warehouse em nuvem.

### 30. No contexto de Change Data Capture (CDC), qual é o principal risco associado ao método baseado em gatilhos (trigger-based)?

- A) A impossibilidade de capturar eventos de exclusão de registros na tabela de origem.
- B) A sobrecarga de desempenho no banco de dados de produção, pois os gatilhos são executados a cada inserção, atualização ou exclusão.
- C) A necessidade de acesso direto aos arquivos físicos de log do sistema operacional.
- D) A dependência de uma coluna de carimbo de data/hora (timestamp) que seja atualizada automaticamente.
- E) A alta latência, já que as mudanças só são detectadas em intervalos programados.

**Resposta: B.**

O gatilho é nativo e captura insert, update e delete. O preço é rodar dentro da transação de produção. Acesso a log é o método log-based. Intervalo programado descreve polling ou timestamp, não trigger.

### 31. Qual serviço da AWS é descrito como uma ferramenta de integração de dados sem servidor (serverless) para trabalhos de ETL orientados por eventos?

- A) Amazon Aurora
- B) AWS Glue
- C) Amazon S3
- D) AWS IoT Greengrass
- E) Amazon Redshift

**Resposta: B) AWS Glue.**

Glue é o serviço de integração sem servidor, com ETL visual, catálogo e escala automática. Greengrass leva ETL para a borda. Redshift é o warehouse onde o ELT roda. S3 armazena. Aurora é a origem transacional da integração zero-ETL.

### 32. Qual das seguintes definições melhor descreve um Data Warehouse no contexto de processamento de dados?

- A) Um repositório central que armazena dados estruturados em tabelas e colunas, otimizado para análise e BI.
- B) Um servidor de processamento secundário que limpa os dados antes de enviá-los para a nuvem.
- C) Um sistema projetado para suportar milhões de requisições de leitura e escrita rápidas para transações diárias.
- D) Uma área de armazenamento temporário (staging area) cujos dados são apagados logo após a extração.
- E) Um local para armazenar exclusivamente dados não estruturados, como áudios e vídeos, sem qualquer organização.

**Resposta: A.**

B descreve o servidor de transformação do ETL. C é banco transacional. D é staging. E é mais perto de um uso ingênuo de data lake.

### 33. Qual é a principal característica de um Data Lake em comparação a um Data Warehouse?

- A) Ele permite armazenar dados estruturados e não estruturados em escala, sem a necessidade de estruturá-los previamente.
- B) Ele funciona apenas com discos rígidos físicos locais, sendo incompatível com a nuvem.
- C) Ele é projetado para apagar os dados automaticamente após a realização de uma consulta analítica.
- D) Ele só aceita dados que já foram processados por uma ferramenta de ETL externa.
- E) Ele organiza os dados obrigatoriamente em tabelas relacionais antes do armazenamento para garantir a performance.

**Resposta: A.**

Lake guarda o dado como ele está (*schema on read*). Warehouse exige esquema na gravação e é otimizado para dado já estruturado.

### 34. Em que cenário o uso do ETL tradicional ainda é frequentemente recomendado em vez do ELT?

- A) Em projetos onde o custo de infraestrutura de nuvem deve ser minimizado a qualquer preço.
- B) Quando se trabalha com bilhões de eventos de mídias sociais que chegam de forma desestruturada.
- C) Quando a velocidade de atualização dos dashboards em tempo real é a prioridade absoluta.
- D) Aplicações de IoT que precisam filtrar e calcular médias de dados de alta frequência na borda (edge) antes de enviar para a nuvem.
- E) Para empresas que não possuem nenhuma regra de negócio definida e desejam apenas explorar os dados.

**Resposta: D.**

Na borda, o ETL filtra, calcula média, preenche falha de série temporal ou converte protocolo e só então manda o valor reduzido. Volume desestruturado, dashboard em tempo real e exploração sem regra fechada puxam para ELT.

### 35. Qual é a principal diferença entre os processos ETL e ELT em relação ao local onde ocorre a transformação dos dados?

- A) No ELT, a transformação é realizada obrigatoriamente em uma staging area externa antes do carregamento final.
- B) No ETL, a transformação ocorre dentro do banco de dados de origem para economizar recursos de rede.
- C) Ambos os processos realizam a transformação exclusivamente no servidor de origem para garantir a integridade.
- D) No ETL, a transformação ocorre após o carregamento, mas antes da disponibilização para os usuários finais.
- E) No ETL, a transformação ocorre em um servidor de processamento secundário, enquanto no ELT ela ocorre no sistema de destino.

**Resposta: E.**

ETL: extrai, transforma fora, carrega o pronto. ELT: extrai, carrega o bruto, transforma dentro do warehouse ou do lake. A alternativa D descreve ELT, não ETL.

### 36. Sobre a compatibilidade de dados, qual afirmação descreve corretamente a vantagem do ELT em relação ao ETL?

- A) O ETL é o único método capaz de integrar dados de aplicações SaaS modernas.
- B) O ELT é limitado apenas a bancos de dados relacionais com colunas e linhas fixas.
- C) O ELT lida melhor com dados não estruturados, como imagens e documentos, carregando-os em seu formato original.
- D) Ambas as abordagens exigem que os dados sejam convertidos em formato tabular antes da extração.
- E) O ETL é superior para dados não estruturados pois define as relações antes do armazenamento.

**Resposta: C.**

ETL brilha em dado estruturado, de um esquema tabular para outro. ELT carrega o formato original e transforma depois, inclusive imagem e documento.

### 37. O Change Data Capture (CDC) baseado em registro (log-based) é frequentemente preferido em ambientes de alto volume por qual motivo?

- A) Ele simplifica a implementação por não exigir acesso privilegiado aos arquivos do banco de dados.
- B) Ele exige a criação de acionadores (triggers) em cada tabela para garantir que nenhuma alteração seja perdida.
- C) Ele lê diretamente os logs de transação, como o Write-Ahead Log (WAL), minimizando a interrupção no sistema de produção.
- D) Ele depende exclusivamente de consultas SQL periódicas para identificar novos registros.
- E) Ele é o método que consome mais recursos de processamento do servidor de origem durante a leitura.

**Resposta: C.**

Ler o WAL evita varrer a tabela e evita gatilho na escrita. O método pede acesso privilegiado ao log. Isso é o contrário da alternativa A. Consulta periódica é polling. Trigger é o outro método, o que mais pesa na origem.

### 38. Como o CDC auxilia em processos de auditoria e monitoramento de dados?

- A) Ao fornecer registros detalhados de quem alterou os dados e quando, atendendo a requisitos regulatórios e análises forenses.
- B) Ao deletar automaticamente dados que não foram modificados nos últimos 30 dias para economizar espaço.
- C) Ao garantir que as transformações de ETL nunca alterem o valor original do dado extraído.
- D) Ao impedir que usuários não autorizados visualizem os dados originais através de criptografia de ponta a ponta.
- E) Ao substituir a necessidade de dashboards de BI, enviando alertas por e-mail a cada inserção.

**Resposta: A.**

O valor de auditoria do CDC é o rastro da mudança: quem, o quê e quando.

---

## Mapa rápido

| # | Tema | Resposta curta |
| --- | --- | --- |
| 1 | Componente que não é do pipeline | Visualização de dados |
| 2 | Sigla ETL | Extract, Transform, Load |
| 3 | Lote vs fluxo | Lote de uma vez; fluxo contínuo |
| 4 | Lote na origem | Processa tudo o que está disponível na hora |
| 5 | Vantagem do lote | Simplicidade da lógica |
| 6 | CDC open source para Kafka | Debezium |
| 7 | Exclusão no RabbitMQ | Apaga após o ACK |
| 8 | Virtualização / `TEMPORARY TABLE` | Visão integrada sem mover o dado |
| 9 | JSON da API | Semiestruturado |
| 10 | Exchange → fila | Binding |
| 11 | Throughput do Kafka | E/S de disco sequencial |
| 12 | Push vs pull | RabbitMQ push, Kafka pull |
| 13 | Inovação do lakehouse | Custo do lake com governança do warehouse |
| 14 | `to_data_stream` | Cada linha vira `Row` |
| 15 | Incremental lote vs fluxo | Periódico de uma vez vs contínuo |
| 16 | SQL contínuo no PyFlink | `INSERT INTO sink SELECT ...` |
| 17 | Caso de uso do Kafka | Streaming |
| 18 | Deduplicação | Remove registro repetido |
| 19 | Lakehouse exige sistema proprietário | Falso |
| 20 | CDC por timestamp | Depende de relógio e da coluna de tempo |
| 21 | Offset | Contador da última mensagem lida |
| 22 | 5 Vs | Volume, velocidade, variedade, veracidade, valor |
| 23 | Derivação | Calcula valor novo por regra de negócio |
| 24 | Segurança do ELT | Acesso granular e MFA no warehouse |
| 25 | CDC por polling | Quando log e trigger são proibidos |
| 26 | Parquet | Armazenamento colunar |
| 27 | Integridade no CDC | Rede, atraso e falha geram divergência |
| 28 | Extração total | Muito volume; só tabela pequena |
| 29 | ELT mais rápido | Carga direta e transformação paralela |
| 30 | Risco do trigger | Sobrecarga na produção |
| 31 | ETL serverless na AWS | AWS Glue |
| 32 | Data Warehouse | Repositório estruturado para BI |
| 33 | Data Lake | Estruturado e não estruturado, sem esquema prévio |
| 34 | ETL ainda recomendado | IoT na borda, filtrar e agregar antes da nuvem |
| 35 | Onde transforma | ETL no servidor intermediário; ELT no destino |
| 36 | Vantagem de compatibilidade do ELT | Não estruturado no formato original |
| 37 | CDC por log | Lê o WAL e quase não interrompe a produção |
| 38 | Auditoria com CDC | Quem alterou e quando |
