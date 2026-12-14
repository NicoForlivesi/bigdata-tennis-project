# Tennis – DAG e tempi dei due job su EMR

## 1. In breve

Il job legge 52,27M punti al servizio (`points.csv`, 5,7 GB), 361K match e 13K giocatori e produce due output:
**Season** (una riga per giocatore e anno) e **Profilo** (classificazione per superficie). Le due versioni restituiscono
gli stessi CSV, byte per byte.

| | Job 1 – non ottimizzato | Job 2 – ottimizzato |
|---|---|---|
| Punti | join con i match **prima** di aggregare | **pre-aggregati** per (match, giocatore al servizio) |
| Match e giocatori | `join` | **broadcast** (`collectAsMap`) |
| Join servizio–risultati | con shuffle | **co-partizionato**, senza shuffle |
| RDD season (usato da entrambi gli output) | non in cache | **in cache** |
| Partizioni | di default (86) | `num_partitions = 8` |
| Shuffle (sort escluso) | 11 | 8 |

Esecuzione su EMR: cluster con 1 master + 2 core `m4.large`. Spark ha usato **un solo executor da 4 core**, quindi gli
stage con 86 task girano a ondate di 4.

**Un job, due output.** Il job concordato è una sola pipeline: lettura → RDD season → due output. In Spark ogni `save` è
un'azione, quindi ogni versione lancia 2 job Spark (il job 2 ne aggiunge altri 2: i `collectAsMap` dei broadcast).
Non sono però due job indipendenti: l'Output 2 riparte dall'RDD season dell'Output 1. Nel job 1 riusa i file di shuffle
(stage skipped), nel job 2 legge la cache. Nei lab ogni job scriveva un solo output; qui i due output condividono la
pipeline, ed è questo che rende utile la cache. Anche preso da solo, ogni output ha più di 2 shuffle.

**History:** `history/eventlog_v2_application_1797276657658_0003_1` (job 1) e `..._0004_1` (job 2). Si aprono nel
History Server locale (http://localhost:18080). Gli screenshot qui sotto vengono da lì: scheda *Jobs* → clic su un job →
*DAG Visualization*.

**Come si legge il DAG:**
- ogni riquadro rosso è uno **stage**; un nuovo stage inizia dove c'è uno **shuffle**;
- i riquadri grigi sono stage **skipped**: Spark riusa i file di shuffle già scritti e non li ricalcola;
- il **puntino verde** indica un RDD in **cache**.

---

## 2. Job 1 – non ottimizzato

![Job Spark del job 1](img/explanation/job1-jobs-table.png)

Il job 1 lancia due job Spark, uno per ogni `save`: Output 1 dura **7,1 min**, Output 2 **17 s**.

### Output 1 (Season) – job Spark 0

![DAG del job 1, Output 1](img/explanation/job1-dag-output1.png)

| Stage | Cosa fa | Dato chiave |
|---|---|---|
| 0 | match → `flatMap` (vittoria/sconfitta) → lato map del `reduceByKey` dei risultati | 1,3 MB |
| 1 | match → `map` (matchId → anno, superficie) → lato sinistro del join | 4,4 MB |
| **2** | **lettura dei 52M punti** → `map` → lato destro del join | **shuffle write 449,6 MB, 52,27M record; 156 s** |
| **3** | **`join` punti–match** → `map` → lato map del `reduceByKey` al servizio | **256 s**, legge 454 MB |
| 4 | `reduceByKey` dei risultati, ripartizionato per il join con il servizio | 2 task |
| 5 | `reduceByKey` al servizio + `join` servizio–risultati → `map` per (giocatore, anno) | 24,4 MB letti |
| 6 | giocatori → `map` → lato del join | 0,35 MB |
| 7 | `reduceByKey` (giocatore, anno) → `map` → lato del join con i giocatori | 46.362 righe |
| 8 | `join` giocatori → `coalesce(1)` | |
| 9 | `sortByKey` → scrittura del CSV | |

Il costo è tutto negli **stage 2 e 3**: 412 s su 429. I 52M punti vengono spostati uno per uno nello shuffle del join
(450 MB) e poi uniti ai match.

Gli stage 4 e 6 risultano lunghi (140 s e 156 s), ma lavorano pochissimo: 4,5 s e 0,7 s di tempo executor. Erano solo in
attesa che i 4 core si liberassero dalle ondate degli stage 2 e 3.

Gli stage piccoli (5, 7) girano con **86 task**, cioè le partizioni di default. Sono tante quante gli split di input del
file da 5,7 GB (64 MB l'uno), anche se qui i dati sono pochi MB.

Nota su Scala: nello stage 4 viene rimescolato solo l'RDD dei risultati. L'RDD al servizio esce già da un `reduceByKey`
con 86 partizioni, e il `join` riusa quel partitioner.

### Output 2 (Profilo) – job Spark 1

![DAG del job 1, Output 2](img/explanation/job1-dag-output2.png)

- **Stage 10–14 grigi (skipped)**: l'RDD season non è in cache, ma Spark **non ricalcola il join dei punti**. I file di
  shuffle scritti per l'Output 1 esistono ancora, perché è lo stesso RDD nello stesso programma, e vengono riusati.
- **Stage 15** rifà solo la parte "stretta" dopo l'ultimo shuffle: rilegge i file di shuffle (24,4 MB), rifà il join
  servizio–risultati e poi applica `filter` (Hard/Clay/Grass) e `map`. Costa 8,9 s.
- Stage 16–21: i 4 shuffle del profilo (`reduceByKey` per giocatore e superficie, `reduceByKey` per giocatore, `join`,
  `reduceByKey` della superficie migliore), il join con i giocatori (stage 18 → 20) e il sort. Sono tutti da pochi MB.

---

## 3. Job 2 – ottimizzato

![Job Spark del job 2](img/explanation/job2-jobs-table.png)

Il job 2 lancia quattro job Spark:
- i due `collectAsMap` che costruiscono i broadcast: match in 13 s, giocatori in 0,4 s;
- Output 1 in **2,4 min**;
- Output 2 in **3 s**.

### Output 1 (Season) – job Spark 2

![DAG del job 2, Output 1](img/explanation/job2-dag-output1.png)

| Stage | Cosa fa | Dato chiave |
|---|---|---|
| **2** | lettura dei 52M punti → `map` → lato map del `reduceByKey` per (match, giocatore al servizio) | **shuffle write 24,0 MB, 722K record; 122 s** |
| **3** | `reduceByKey` (pre-aggregazione) → `map` con **broadcast** dei match → `filter` → `map` | **8 task, 10 s** |
| 4 | match → `flatMap` → lato map del `reduceByKey` dei risultati (in parallelo allo stage 2) | 1,3 MB |
| **5** | **due `reduceByKey` + `join` nello stesso stage** → `map` (**cache**, puntino verde) → `map` | 3,4 s |
| 6 | `reduceByKey` (giocatore, anno) → `map` con **broadcast** dei giocatori → `filter` → `coalesce(1)` | |
| 7 | `sortByKey` → scrittura del CSV | |

Dove si vede ogni ottimizzazione:
- **Pre-aggregazione (stage 2 → 3):** il `reduceByKey` combina i punti già sul lato map, quindi nello shuffle passano
  722K record (24 MB) invece di 52M (450 MB). È **18,7 volte meno**. Lo stage successivo scende da 256 s a 10 s.
- **Broadcast:** nel DAG non ci sono stage che leggono `textFile` dei match o dei giocatori per fare un join. Al loro posto
  ci sono due piccoli job `collectAsMap` (13,7 s in tutto), poi un `map` che cerca il valore nella mappa broadcast.
- **Join co-partizionato (stage 5):** le due frecce dei `reduceByKey` entrano nel `join` **dentro lo stesso stage**. Il join
  non crea un nuovo stage, quindi nessuno shuffle. Entrambi i lati escono da `reduceByKey(..., num_partitions)`, quindi
  hanno lo stesso partitioner. Nel job 1 serviva lo stage 4 in più.
- **Cache (stage 5, puntino verde):** l'RDD season viene salvato in memoria mentre si calcola l'Output 1.
- **`num_partitions = 8`:** gli stage dopo la lettura hanno 8 task invece di 86.

### Output 2 (Profilo) – job Spark 3

![DAG del job 2, Output 2](img/explanation/job2-dag-output2.png)

- Stage 8–10 grigi (skipped), come nel job 1.
- **Stage 11** parte dal puntino verde: legge l'RDD season **dalla cache**, con 16,7 MB di input, 82.107 record e
  0 byte di shuffle letti. Il join servizio–risultati non viene rifatto: 0,4 s contro gli 8,9 s dello stage 15 del job 1.
- Stage 12–16: gli stessi 4 shuffle del profilo, con 8 task ciascuno. Il join con i giocatori è sostituito dal broadcast
  (stage 15), quindi manca lo stage che nel job 1 leggeva `players.csv`.

La cache qui fa guadagnare **poco** (circa 8 s), perché anche senza cache il job 1 riusa i file di shuffle e salta il
lavoro pesante. Il grosso del guadagno viene da pre-aggregazione e broadcast.

---

## 4. Confronto dei tempi

| | Job 1 | Job 2 | |
|---|---|---|---|
| **Durata dell'applicazione** | **459 s** | **173 s** | **2,6× più veloce** |
| `collectAsMap` (broadcast) | – | 13,7 s | |
| Output 1 (job Spark) | 7,1 min (429 s) | 2,4 min (141 s) | 3,0× |
| Output 2 (job Spark) | 17 s | 3 s | |
| Shuffle write totale | 500,7 MB | 44,8 MB | 11× meno |
| Shuffle dei punti | 449,6 MB (52M record) | 24,0 MB (722K record) | 18,7× meno |
| Stage eseguiti / saltati | 17 / 5 | 14 / 3 | |
| Task | 702 | 144 | |
| Input letto | 5,8 GB | 5,8 GB + 16,7 MB dalla cache | uguale |

Timeline del job 1: il job Spark 0 (Output 1) occupa quasi tutta l'applicazione.

![Timeline del job 1](img/explanation/job1-timeline.png)

Timeline del job 2: prima i due `collectAsMap`, poi l'Output 1 molto più corto.

![Timeline del job 2](img/explanation/job2-timeline.png)

**Da dove viene il 2,6×:**
- Entrambi i job leggono gli stessi 5,7 GB da S3: è la parte fissa, circa 120-150 s.
- Il job 1 aggiunge lo shuffle dei 52M punti e il join (stage 3, 256 s). Il job 2 lo sostituisce con la pre-aggregazione
  (stage 3, 10 s): da solo questo vale quasi tutta la differenza.
- Il resto arriva da meno stage e meno task (broadcast, join senza shuffle, 8 partizioni) e dalla cache nell'Output 2.
- Il guadagno è limitato dalla lettura del file, che è uguale per i due job. Inoltre si è usato un solo executor da
  4 core: con più executor la lettura si dividerebbe tra più nodi.

---

## 5. Un solo executor: shuffle senza rete

**Configurazione.** Cluster e `spark-submit` sono quelli di default del lab (`docs/deploying-spark.md`): 1 master + 2 core
`m4.large`, `--deploy-mode cluster`, nessuna opzione sulle risorse. Nella scheda *Environment* della history si vedono
i default EMR: `spark.executor.memory = 4269M`, `spark.executor.cores = 4`, `spark.dynamicAllocation.enabled = true`.

**Perché un solo executor.** YARN assegna i container in base alla memoria:
- in `cluster` mode il driver non gira sul master ma su uno dei due core node (2 GB + overhead ≈ 2,4 GB);
- un m4.large ha 8 GB, e YARN ne mette a disposizione circa 6 per nodo (default EMR, stima);
- un executor chiede 4269 MB + 10% di overhead ≈ 4,7 GB. Sul nodo del driver restano ~3,6 GB e non ci sta; sull'altro
  nodo ne entra uno solo.

Quindi il cluster usa **1 executor da 4 core**. Il secondo core node ospita solo il driver. Nella scheda *Executors*
compaiono il driver e l'executor `1`, su due host diversi, che si scambiano tra job 1 e job 2.

**Conseguenza: shuffle tutto locale.** Ogni task di uno stage legge i blocchi di shuffle scritti dagli executor dello
stage precedente: dallo stesso nodo li legge in locale, dagli altri nodi li scarica in rete. Con un solo executor è
tutto locale. Nelle metriche dei task: shuffle read **locale** 503,4 MB (job 1) e 43,5 MB (job 2), **remoto 0 MB** in
entrambi. L'unico I/O di rete è la lettura da S3.

**Cosa resta valido.** Partizioni, task, stage, shuffle su disco e DAG non cambiano. Le due versioni sono state eseguite
nelle stesse condizioni, quindi il 2,6× misura le ottimizzazioni. Il README del lab dice che il cluster si può cambiare
per il progetto "to increase the computational power if needed": è una questione di potenza di calcolo, non una
richiesta di verificare il traffico di rete.

**Con più executor su nodi diversi** circa (k−1)/k dei byte di shuffle passerebbero in rete (k = nodi con executor):
- il job 1 trasferirebbe gran parte dei ~450 MB dei punti, mentre il job 2 ne sposta ~24 MB, e il join co-partizionato
  e i broadcast non usano la rete;
- la lettura da S3, comune ai due job, si dividerebbe su più core, quindi gli shuffle peserebbero di più sul totale.

Il 2,6× è quindi una **stima prudente**. Il distacco probabilmente crescerebbe, ma di poco: lo stage 3 del job 1 dura
256 s senza un byte in rete, quindi il suo costo è soprattutto CPU e disco (serializzare, ordinare, scrivere e rileggere
52M record), non trasferimento.

**Come avere più executor** (non fatto, formule del lab 104): executor più piccoli, ad esempio `--executor-memory 2g
--executor-cores 2`, oppure `--deploy-mode client` (driver sul master), oppure un cluster più grande.
