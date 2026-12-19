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
| Dopo il join del profilo | `map` (perde il partitioner) | `mapValues` (lo mantiene) |
| Shuffle (sort escluso) | 11 | 7 |

Ogni ottimizzazione è spiegata con il codice dei due job nella sezione 6.

Esecuzione su EMR: cluster con 1 master + 2 core `m4.large`. Spark ha usato **un solo executor da 4 core**, quindi gli
stage con 86 task girano a ondate di 4.

**Un job, due output.** Il job concordato è una sola pipeline: lettura → RDD season → due output. In Spark ogni `save` è
un'azione, quindi ogni versione lancia 2 job Spark (il job 2 ne aggiunge altri 2: i `collectAsMap` dei broadcast).
Non sono però due job indipendenti: l'Output 2 riparte dall'RDD season dell'Output 1. Nel job 1 riusa i file di shuffle
(stage skipped), nel job 2 legge la cache. Nei lab ogni job scriveva un solo output; qui i due output condividono la
pipeline, ed è questo che rende utile la cache. Anche preso da solo, ogni output ha più di 2 shuffle.

**History (run 1):** `history/eventlog_v2_run1-1exec_job1_application_1797276657658_0003_1` (job 1) e
`history/eventlog_v2_run1-1exec_job2_application_1797382288876_0002_1` (job 2); quelle della run 2 sono nella sezione 5.
Il job 2 è stato rieseguito il 16/12 dopo una correzione (`mapValues` al posto di `map` nel profilo, sezione 3) su un
nuovo cluster con la stessa configurazione; il job 1 non è cambiato e la sua history è quella del 14/12. Si aprono nel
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
- Output 1 in **1,5 min** (88 s);
- Output 2 in **2 s**.

### Output 1 (Season) – job Spark 2

![DAG del job 2, Output 1](img/explanation/job2-dag-output1.png)

| Stage | Cosa fa | Dato chiave |
|---|---|---|
| **2** | lettura dei 52M punti → `map` → lato map del `reduceByKey` per (match, giocatore al servizio) | **shuffle write 24,0 MB, 722K record; 73 s** |
| **3** | `reduceByKey` (pre-aggregazione) → `map` con **broadcast** dei match → `filter` → `map` | **8 task, 7 s** |
| 4 | match → `flatMap` → lato map del `reduceByKey` dei risultati (in parallelo allo stage 2) | 1,3 MB |
| **5** | **due `reduceByKey` + `join` nello stesso stage** → `map` (**cache**, puntino verde) → `map` | 3,1 s |
| 6 | `reduceByKey` (giocatore, anno) → `map` con **broadcast** dei giocatori → `filter` → `coalesce(1)` | |
| 7 | `sortByKey` → scrittura del CSV | |

Dove si vede ogni ottimizzazione:
Il job 2 applica tre ottimizzazioni: aggrega prima del join (pre-aggregazione), sostituisce i join con il broadcast, e aggiunge partizioni, join co-partizionato e cache.
- **Pre-aggregazione (stage 2 → 3):** il `reduceByKey` combina i punti già sul lato map, quindi nello shuffle passano
  722K record (24 MB) invece di 52M (450 MB). È **18,7 volte meno**. Lo stage successivo scende da 256 s a 7 s.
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
- Stage 12–13: gli shuffle per (giocatore, superficie) e per giocatore, con 8 task ciascuno.
- **Stage 14 (partitioner mantenuto):** `join` → tre `mapValues` → `reduceByKey` della superficie migliore sono **nello
  stesso stage**. Il join esce con il partitioner di `num_partitions`; `mapValues` non cambia la chiave e lo conserva (una
  `map` lo cancellerebbe anche lasciando la chiave uguale: lab 102, slide 59 ed esercizio 102-2), quindi il `reduceByKey`
  sulla stessa chiave (`playerId`) non rimescola i dati. Nella prima versione c'era una `map` e uno stage in più. Il join con
  i giocatori è sostituito dal broadcast, quindi manca anche lo stage che nel job 1 leggeva `players.csv`.
- Shuffle del profilo: 3 nel job 2 contro 5 nel job 1.

La cache qui fa guadagnare **poco** (circa 8 s), perché anche senza cache il job 1 riusa i file di shuffle e salta il
lavoro pesante. Il grosso del guadagno viene da pre-aggregazione e broadcast.

---

## 4. Confronto dei tempi

| | Job 1 | Job 2 | |
|---|---|---|---|
| **Durata dell'applicazione** | **459 s** | **119 s** | **3,9× più veloce** |
| `collectAsMap` (broadcast) | – | 13,0 s | |
| Output 1 (job Spark) | 7,1 min (429 s) | 1,5 min (88 s) | 4,9× |
| Output 2 (job Spark) | 17 s | 2 s | |
| Shuffle write totale | 500,7 MB | 44,6 MB | 11× meno |
| Shuffle dei punti | 449,6 MB (52M record) | 24,0 MB (722K record) | 18,7× meno |
| Stage eseguiti / saltati | 17 / 5 | 13 / 3 | |
| Task | 702 | 136 | |
| Input letto | 5,8 GB | 5,8 GB + 16,7 MB dalla cache | uguale |

Timeline del job 1: il job Spark 0 (Output 1) occupa quasi tutta l'applicazione.

![Timeline del job 1](img/explanation/job1-timeline.png)

Timeline del job 2: prima i due `collectAsMap`, poi l'Output 1 molto più corto.

![Timeline del job 2](img/explanation/job2-timeline.png)

**Da dove viene il 3,9×:**
- Entrambi i job leggono gli stessi 5,7 GB da S3 (stage 2): è la parte comune, 156 s nel job 1 (che scrive anche 450 MB
  di shuffle) e 73 s nel job 2.
- Il job 1 aggiunge lo shuffle dei 52M punti e il join (stage 3, 256 s). Il job 2 lo sostituisce con la pre-aggregazione
  (stage 3, 7 s): da solo questo vale quasi tutta la differenza.
- Il resto arriva da meno stage e meno task (broadcast, join senza shuffle, 8 partizioni, partitioner mantenuto) e dalla
  cache nell'Output 2.
- **Attenzione alla variabilità tra run.** Il job 2 è stato eseguito due giorni dopo il job 1, su un cluster nuovo con la
  stessa configurazione. Lo stage 2 del job 2 (stesso codice) ha impiegato 122 s nella prima esecuzione (14/12) e 73 s in
  quella attuale (126 s di CPU contro 199 s): le macchine EC2 assegnate cambiano (generazione di CPU, istanze condivise,
  velocità di S3), e con 4 core su 2 vCPU la differenza si amplifica. La correzione del profilo vale meno di 1 s. Con la
  prima esecuzione del job 2 il rapporto era **2,6×**: il guadagno reale nelle stesse condizioni è tra 2,6× e 3,9×.
- Si è usato un solo executor da 4 core: con più executor la lettura si divide tra più nodi (sezione 5).

---

## 5. Più executor: shuffle in rete

### Run 1: un solo executor, shuffle senza rete

**Configurazione.** Cluster e `spark-submit` sono quelli di default del lab (`docs/deploying-spark.md`): 1 master + 2 core
`m4.large`, `--deploy-mode cluster`, nessuna opzione sulle risorse. Nella scheda *Environment* della history si vedono
i default EMR: `spark.executor.memory = 4269M`, `spark.executor.cores = 4`, `spark.dynamicAllocation.enabled = true`.

**Perché un solo executor.** In `cluster` mode il driver gira su uno dei due core node (2 GB + overhead ≈ 2,4 GB). Un
m4.large ha 8 GB, YARN ne offre circa 6, e un executor chiede 4269 MB + 10% di overhead ≈ 4,7 GB: sul nodo del driver
non ci sta, sull'altro ne entra uno solo. Quindi **1 executor da 4 core**, su un nodo che ha solo 2 vCPU.

**Conseguenza.** Ogni task legge i blocchi di shuffle dello stage precedente: in locale se sono sullo stesso nodo, in
rete se sono su altri nodi. Con un solo executor è tutto locale: shuffle read remoto **0 MB** in entrambi i job.

### Run 2: 4 executor, configurati con le formule del lab 104

Le formule del lab 104 non si applicano agli m4.large: con 2 core, executor per nodo = ⌊(2 − 1) / 3⌋ = 0. Si è usato
quindi il nodo dell'"Example 2" delle slide (4 core, 16 GB), cioè `m4.xlarge`. L'esempio usa 9 nodi, ma il Learner Lab
ha rifiutato 9 core node (il cluster è stato terminato in fase di provisioning), quindi i core node sono **5**.

| Parametro | Formula | Valore |
|---|---|---|
| `--executor-cores` | 3-5, usando (4 − 1) core per nodo (1 per i daemon) | 3 |
| executor per nodo | ⌊(4 − 1) / 3⌋ | 1 |
| `--num-executors` | 5 nodi × 1 − 1 (un posto per l'AM, che in cluster mode contiene il driver) | 4 |
| `--executor-memory` | 16 × 0,75 × (1 − 0,1) / 1 = 10,8 GB → 10g (11g + overhead supera i 12 GB per container di YARN) | 10g |
| `--driver-memory` / `--driver-cores` | | 2g / 1 |
| `spark.dynamicAllocation.enabled` | altrimenti `--num-executors` è solo il valore iniziale | false |

Nel job 2 `num_partitions` passa da 8 a **24** = 2 × 12 core degli executor (stessa regola: 2 task per core). Il codice
è lo stesso; gli output sono identici, byte per byte, tra job 1 e job 2 e rispetto alla run 1.

**History (run 2):** `history/eventlog_v2_run2-4exec_job1_application_1797332667320_0005_1` (job 1, 15/12) e
`history/eventlog_v2_run2-4exec_job2_application_1797383343044_0002_1` (job 2, rieseguito il 16/12 dopo la correzione,
su un nuovo cluster con la stessa configurazione). Nella scheda *Executors* ci sono 4 executor da 3 core su 4 host diversi.

| | Job 1, run 1 | Job 1, run 2 | Job 2, run 1 | Job 2, run 2 |
|---|---|---|---|---|
| Executor | 1 × 4 core | 4 × 3 core | 1 × 4 core | 4 × 3 core |
| **Durata dell'applicazione** | 459 s | **84 s** | 119 s | **49 s** |
| Output 1 (job Spark) | 429 s | 69 s | 88 s | 26 s |
| Shuffle write | 500,7 MB | 500,7 MB | 44,6 MB | 51,4 MB |
| Shuffle read **remoto** | 0 MB | **392,6 MB (74%)** | 0 MB | **35,9 MB (68%)** |
| Fetch wait (somma sui task) | 0,2 s | 3,8 s | 0 s | 0,7 s |
| Job 1 / job 2 | 3,9× | | | |
| Job 1 / job 2, run 2 | | 1,7× | | |

**Lo shuffle passa in rete.** Con k = 4 nodi circa (k − 1)/k = 3/4 dei byte di shuffle arrivano da altri nodi: 74% nel
job 1, 68% nel job 2 (colonna *Remote Bytes Read* nella scheda *Stages*). Il job 2 scrive un po' più di shuffle (51,4
contro 44,6 MB) perché ha 24 partizioni invece di 8.

**L'overhead della rete è piccolo.** Il *fetch wait time* (tempo in cui i task aspettano i blocchi di shuffle) sale da
0,2 a 3,8 s nel job 1, ma è sommato su tutti i task. Nello stage del join dei punti (stage 4 della run 2: 454 MB letti,
341 MB in rete) i task lavorano 394 s, di cui 372 s di CPU e solo 0,6 s di fetch wait. Lo shuffle costa soprattutto
serializzare, ordinare, scrivere e rileggere 52M record, non trasferirli: m4.xlarge ha una rete veloce rispetto a
questi volumi.

**Perché la run 2 è così più veloce.** Non solo per i 12 core contro 4. Nella run 1 lo stesso stage del join impiegava
1.011 s di task con solo 439 s di CPU e 89 s di GC: 4 task contemporanei su un nodo con 2 vCPU, quindi i task aspettavano
la CPU. Nella run 2 (3 core su 4 vCPU, uno lasciato ai daemon) la CPU è il 94% del tempo dei task e il GC scende a 10 s.
È l'effetto delle regole del lab 104.

**Il vantaggio del job 2 scende da 3,9× a 1,7×.** Il lavoro in più del job 1 (shuffle e join di 52M record) si divide
bene su 12 core. Nel job 2 pesa di più la parte fissa: lettura dei 5,7 GB da S3 (~18 s), i due `collectAsMap` sul driver
(~10 s), l'avvio. Più risorse riducono il distacco, ma l'ottimizzazione resta: ~10× meno shuffle, 18,7× meno shuffle dei
punti, 84 s contro 49 s. Qui la variabilità tra run pesa poco: la prima esecuzione del job 2 sullo stesso tipo di cluster
aveva impiegato 53 s (1,6×).

**Limiti del confronto tra run 1 e run 2.** Cambiano insieme tipo di nodo, numero di core ed executor (e, nel job 2, le
partizioni): la differenza di tempo non misura solo la rete. L'effetto della rete si legge nello shuffle read remoto e
nel fetch wait. Anche dentro ciascuna run job 1 e job 2 sono stati eseguiti in giorni diversi, su cluster diversi con la
stessa configurazione: shuffle, stage e task si confrontano in modo esatto, i tempi con la variabilità vista sopra.

---

## 6. Le ottimizzazioni, una per una

Per ognuna: il codice dei due job, perché è un'ottimizzazione, la verifica su DAG e tempi, cosa dire all'orale. Il codice è quello del notebook
(PySpark), abbreviato con `...`; la versione Scala ha le stesse catene. I numeri sono della run 1, salvo dove indicato.

### 6.1 Pre-aggregazione dei punti (la più importante)

```python
# Job 1: prima il join, poi l'aggregazione
rddServe = rddPoints.\
    map(lambda x: (x[0], (x[1], 1, ...))).\
    join(rddMatchesKV).\
    map(...).\
    reduceByKey(lambda x, y: (x[0]+y[0], ...))

# Job 2: prima l'aggregazione per (match, giocatore al servizio), poi il lookup dei match
rddServe = rddPoints.\
    map(lambda x: ((x[0], x[1]), (1, ...))).\
    reduceByKey(lambda x, y: (x[0]+y[0], ...), num_partitions).\
    map(lambda x: (x[0][1], bRddMatches.value.get(x[0][0]), x[1])).\
    filter(lambda x: x[1] is not None).\
    map(lambda x: ((x[0], x[1][0], x[1][1]), x[2])).\
    reduceByKey(lambda x, y: (x[0]+y[0], ...), num_partitions)
```

**"Pre" vuol dire prima del join, non "senza shuffle".** Il `reduceByKey` fa comunque lo shuffle, ma in tre passi:
1. *combine* locale: ogni task somma i punti con la stessa chiave presenti nella **sua** partizione;
2. shuffle dei soli risultati parziali;
3. somma finale dei parziali arrivati da partizioni diverse.

```
Partizione A: (m1, Sinner) → 40 punti ─┐
                                       ├─ shuffle → (m1, Sinner) → 75 punti     (2 record spostati, non 75)
Partizione B: (m1, Sinner) → 35 punti ─┘
```

Nello shuffle passano **722K record (24 MB) invece di 52,27M (450 MB)**. 722K ≈ 361K match × 2 giocatori: quasi un record
per chiave, perché nel file i punti di un match sono vicini e stanno quasi sempre nella stessa partizione.

**Spark lo fa da solo?** Il combine locale è incluso in `reduceByKey` (la funzione deve essere associativa e commutativa),
ma non in `groupByKey` né in `join`, che spostano tutti i record. Anche il job 1 usa `reduceByKey`, ma **dopo** il join:
il combine arriva quando i 52M punti sono già stati spostati. Con gli RDD Spark non anticipa l'aggregazione: lo abbiamo
fatto noi.

**I `map` prima del secondo `reduceByKey` non sono un errore.** Perdono il partitioner, ma la chiave cambia davvero, da
(match, giocatore) a (giocatore, anno, superficie): lo shuffle è necessario (confronta con 6.5).

**Verifica (DAG e tempi).**

![DAG: pre-aggregazione](img/explanation/opt1-preaggregation.png)

Nel job 1 gli stage 1 e 2 (match e punti) entrano nel `join` dello stage 3. Nel job 2 lo stage 3 parte da un
`reduceByKey`: il join non c'è più.

| | Job 1 | Job 2 |
|---|---|---|
| Shuffle write dei punti (stage 2) | 449,6 MB, 52,27M record | **24,0 MB, 722K record** |
| Stage 2 (lettura + scrittura dello shuffle) | 156 s | 73 s |
| Stage 3 (`join` / `reduceByKey` + lookup) | 256 s | **7 s** |
| Stage 3, tempo totale dei task | 1.011 s | 27 s |
| Run 2 (4 executor), stesso passaggio | 35 s (stage 4) | 2,7 s (stage 3) |

Effettiva: vale quasi tutta la differenza tra i due job. I tempi dello stage 3 misurano pre-aggregazione e broadcast dei
match **insieme**; il calo dello shuffle da 450 a 24 MB è invece merito della sola pre-aggregazione.

> **All'orale:** "La pre-aggregazione non elimina lo shuffle, lo riduce: `reduceByKey` combina prima in locale e trasferisce
> solo i parziali, 722K record invece di 52 milioni."

### 6.2 Broadcast di match e giocatori

```python
# Job 1
    join(rddMatchesKV)

# Job 2
bRddMatches = sc.broadcast(rddMatches.map(lambda x: (x[0], (x[3], x[4]))).collectAsMap())
...
    map(lambda x: (x[0][1], bRddMatches.value.get(x[0][0]), x[1])).\
    filter(lambda x: x[1] is not None)
```

**Perché è un'ottimizzazione.** Il join richiede di portare le stesse chiavi nella stessa partizione, quindi uno shuffle.
Con il broadcast ogni **executor** ha una copia in sola lettura della mappa, e `.value.get(k)` è una lettura in memoria
dentro un `map`: nessuno shuffle. `map` + `filter` (scarta i match non trovati) equivalgono a un inner join.

**Il costo.** `collectAsMap` porta i dati sul driver, poi gli executor ne scaricano una copia: circa 13 s in tutto. Dopo la
pre-aggregazione anche un join normale muoverebbe solo 722K record, quindi il guadagno del solo broadcast è probabilmente
limitato (non è stato misurato separatamente).

**E la soglia di 10 MB della teoria?** `matches.csv` pesa 50 MB, `players.csv` 0,45 MB. I 10 MB sono il default di
`spark.sql.autoBroadcastJoinThreshold`, con cui **Spark SQL** sceglie da solo il broadcast join (slide 295: "some people
increase it to GB levels"). Con gli RDD lo decidiamo noi e il limite vero è la memoria di driver ed executor. Dei match
teniamo solo `match_id → (anno, superficie)`, poche decine di MB contro executor da 4 GB (run 1) e 10 GB (run 2).

**Verifica (DAG e tempi).** Esempio con i giocatori, Output 1:

![DAG: broadcast](img/explanation/opt2-broadcast.png)

Nel job 1 servono uno stage che legge i giocatori (6), uno che prepara l'altro lato (7) e il `join` (8). Nel job 2 tutto sta
nello stage 6: `reduceByKey` → `map` (lookup) → `filter`.

| | Job 1 | Job 2 |
|---|---|---|
| Join con i giocatori | 2 shuffle (uno per output) | **0** |
| Shuffle write dei match per il join | 4,4 MB (stage 1) | **0** |
| Output 1, da (giocatore, anno) al `coalesce` | 5,8 s (stage 7 + 8) | 1,0 s (stage 6) |
| Costo dei `collectAsMap` | – | 12,9 s (match 12,6 + giocatori 0,3) |

Il DAG prova che i join e i loro shuffle spariscono. Sui tempi serve prudenza: il broadcast dei match costa 12,6 s e il suo
guadagno non è separabile da quello della pre-aggregazione; nei 5,8 s contro 1,0 s contano anche le 86 partizioni contro 8.

> **All'orale:** "I 10 MB sono la soglia automatica di Spark SQL. Noi usiamo gli RDD e facciamo il broadcast a mano: la mappa
> sta comodamente in memoria ed evitiamo lo shuffle del join."

### 6.3 Join co-partizionato e `num_partitions`

```python
# Job 1
rddServe   = ... reduceByKey(f)                    # 86 partizioni, ereditate dai punti
rddResults = ... reduceByKey(g)                    # 2 partizioni, ereditate dai match
rddSeason  = rddServe.join(rddResults)             # shuffle

# Job 2
rddServe   = ... reduceByKey(f, num_partitions)    # 8 partizioni
rddResults = ... reduceByKey(g, num_partitions)    # 8 partizioni
rddSeasonCached = rddServe.join(rddResults, num_partitions)...   # nessuno shuffle
```

**`num_partitions`** è il numero di partizioni in uscita dallo shuffle, cioè di reduce task. Ogni chiave va nella
partizione `hash(chiave) % n`. Con **stessa chiave e stesso n**, una chiave sta nella partizione con lo stesso numero in
entrambi gli RDD: sono *co-partizionati* e il join unisce la 3 con la 3, la 4 con la 4, senza spostare dati.

- I due `reduceByKey` fanno comunque il loro shuffle: si evita solo quello **in più** del join (stage 4 del job 1).
- Conta che i due lati arrivino già con lo stesso partitioner, non il parametro scritto nel `join`.
- Il guadagno del singolo shuffle è piccolo (82K record). In più si passa da 86 task quasi vuoti a 8 per stage. I task di
  **lettura** non cambiano: dipendono dagli split del file.

**Verifica (DAG e tempi).**

![DAG: join co-partizionato](img/explanation/opt3-copartitioned-join.png)

Nel job 1 il `reduceByKey` dei risultati è in uno stage a parte (4) e una freccia tra stage, cioè uno shuffle, lo porta al
`join`. Nel job 2 i due `reduceByKey` e il `join` sono tutti nello stage 5.

| | Job 1 | Job 2 |
|---|---|---|
| Shuffle in più per il join | 1,4 MB, 82K record (stage 4) | **0** |
| Stage del join (stage 5) | 7,2 s, 86 task | **3,1 s, 8 task** |
| Task totali dell'applicazione | 702 | **136** |

Effettiva, ma piccola: circa 4 s nello stage 5, dovuti soprattutto al minor numero di partizioni.

> **All'orale:** "I due RDD escono da `reduceByKey` con la stessa chiave e lo stesso numero di partizioni, quindi hanno lo
> stesso partitioner: il join resta nello stesso stage."

### 6.4 Cache dell'RDD season

```python
# Job 1
rddSeason = rddServe.join(rddResults).map(...)

# Job 2
rddSeasonCached = rddServe.join(rddResults, num_partitions).map(...).cache()
...                                                # Output 1, poi Output 2
rddSeasonCached.unpersist()
```

**Perché è un'ottimizzazione.** Spark è *lazy*: un RDD è una ricetta e ogni `write` (azione) la ripercorre. `cache()` da solo
non calcola nulla; l'Output 1 calcola l'RDD e lo salva in memoria, l'Output 2 lo legge da lì.

**Perché lì.** È l'ultimo passo comune ai due output (dopo, l'Output 2 filtra le superfici) e i dati sono già piccoli: 82K
record.

**Perché guadagna poco (circa 8 s).** Anche senza cache Spark non rilegge i 5,7 GB: riusa i file di shuffle già scritti
(stage *skipped*) e rifà solo ciò che segue l'ultimo shuffle. Parte degli 8 s dipende anche dalle 8 partizioni contro 86.

**Con 4 executor funziona allo stesso modo.** I file di shuffle restano sul disco del nodo che li ha scritti, ma il driver sa
dove sono (*MapOutputTracker*) e i task li leggono in rete se sono altrove. Per la cache, invece, Spark cerca di mandare il
task dove sono i dati. Se si perde un executor, si ricalcolano solo le parti mancanti (*lineage*).

**Verifica (DAG e tempi).**

![DAG: cache](img/explanation/opt4-cache.png)

In entrambi gli stage precedenti sono grigi (*skipped*). Nel job 2 però c'è il **puntino verde**: Spark disegna ancora
`reduceByKey` e `join` sopra il puntino, ma non li esegue. Lo provano i 0 byte di shuffle letti.

| Inizio dell'Output 2 | Job 1 (stage 15) | Job 2 (stage 11) |
|---|---|---|
| Legge | 24,4 MB di shuffle | **16,7 MB dalla cache**, 0 byte di shuffle |
| Run 1 (1 executor) | 8,9 s | **0,4 s** |
| Run 2 (4 executor) | 1,4 s, 18,3 MB in rete (75%) | **0,16 s** |

> **All'orale:** "Season è l'ultimo passo comune ai due output. La cache fa guadagnare pochi secondi, perché Spark salterebbe
> comunque gli stage pesanti riusando i file di shuffle."

### 6.5 `mapValues` al posto di `map` nel profilo

```python
# Job 1
    join(rddCareerTotal).\
    map(lambda x: (x[0], (x[1][0][0], ...))).\     # stessa chiave, ma perde il partitioner
    mapValues(...).mapValues(...).\
    reduceByKey(...)                               # shuffle

# Job 2
    join(rddCareerTotal, num_partitions).\
    mapValues(lambda v: (v[0][0], ...)).\          # mantiene il partitioner
    mapValues(...).mapValues(...).\
    reduceByKey(..., num_partitions)               # nessuno shuffle
```

**Perché è un'ottimizzazione.** Dopo il join le righe di un giocatore sono già nella stessa partizione, e il `reduceByKey`
usa la stessa chiave. Spark però non guarda dentro la funzione: `map` **potrebbe** cambiare la chiave, quindi scarta il
partitioner e rifà lo shuffle. `mapValues` vede solo il valore, quindi la chiave è garantita. I `mapValues` successivi
del job 1 non bastano: il partitioner è già perso.

**Regola:** chiave invariata → `mapValues`; chiave che cambia → `map`, e lo shuffle successivo è inevitabile.

**Verifica (DAG e tempi).**

![DAG: mapValues](img/explanation/opt5-mapvalues.png)

Nel job 1 il `reduceByKey` è in un altro stage (20) rispetto al `join` (19). Nel job 2 `join`, `mapValues` e `reduceByKey`
sono in fila nello stage 14.

| | Job 1 | Job 2 |
|---|---|---|
| Shuffle tra `join` e `reduceByKey` | 0,25 MB, 13K record | **0** |
| Durata | 3,1 s (stage 19 + 20) | **0,6 s** (stage 14) |

Il DAG prova che lo shuffle sparisce. In tempo il guadagno è minimo: nella prima versione del job 2, che aveva ancora la
`map`, lo stage in più durava circa 0,6 s. Il resto della differenza viene dalle partizioni e dal broadcast dei giocatori.
Su dati grandi lo stesso errore costerebbe molto.

> **All'orale:** "Con `map` Spark perde il partitioner perché la chiave potrebbe essere cambiata. Con `mapValues` è garantita
> invariata, quindi il `reduceByKey` per giocatore non rifà lo shuffle."

### 6.6 Riepilogo: le ottimizzazioni sono state effettive?

| Ottimizzazione | Prova nel DAG | Prova nei numeri (run 1) | Peso |
|---|---|---|---|
| Pre-aggregazione | nessun `join` nello stage 3 | shuffle 450 → 24 MB; stage 3 256 → 7 s (con il broadcast) | **molto alto** |
| Broadcast | spariscono i join con match e giocatori | 2 shuffle in meno (giocatori); costa 12,9 s | non isolato |
| Join co-partizionato + partizioni | `join` nello stesso stage dei `reduceByKey` | 1 shuffle in meno; task 702 → 136 | basso |
| Cache | puntino verde | 8,9 → 0,4 s, 0 byte di shuffle | basso |
| `mapValues` | `join` e `reduceByKey` nello stesso stage | 1 shuffle in meno | minimo |

**Shuffle da 11 a 7:** −2 join con i giocatori, −1 join servizio–risultati, −1 `reduceByKey` del profilo. Lo shuffle del join
punti–match non sparisce: è sostituito da quello, molto più piccolo, della pre-aggregazione.

I byte, i record e gli stage sono confronti esatti; i tempi risentono della variabilità tra cluster (sezione 4).
