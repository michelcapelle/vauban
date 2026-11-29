# PDF Translation Script with Local LLM

Een Python-script dat PDF-bestanden in elke taal naar het Engels vertaalt met behulp van een lokale LLM (Language Model) via Ollama.

## Vereisten

### Python Packages

Installeer de packages met `python -m pip install -r requirements.txt`:
- `PyPDF2` - PDF tekst-extractie
- `reportlab` - PDF generatie
- `langdetect` - Taaldetectie
- `requests` - HTTP verzoeken naar Ollama
- `pika` - RabbitMQ-client

### RabbitMQ en gedeelde opslag

Start Docker Desktop en voer in de projectmap uit:

```bash
docker compose up -d --wait
```

De eerste keer worden de RabbitMQ- en Ollama-images gedownload. RabbitMQ luistert alleen op `localhost:5672` en bewaart de wachtrijgegevens in een Docker-volume. Stop de container met `docker compose stop`; start hem opnieuw met `docker compose up -d --wait`. De standaard `guest`/`guest`-account is alleen bedoeld voor lokaal gebruik. Controleer bij problemen `docker compose ps` en `docker compose logs rabbitmq`.

Volg de wachtrij via de RabbitMQ Management UI op http://localhost:15672. Log in met `guest` / `guest` en selecteer onder **Queues and Streams** de wachtrij `pdf_translation_pages_parallel` om wachtende en nog niet bevestigde berichten te zien. De managementpoort is alleen bereikbaar op de lokale computer.

Start RabbitMQ voordat je taken indient of de worker start. Standaard gebruikt het script `amqp://guest:guest@localhost:5672/%2F`. De RabbitMQ-gebruiker moet de wachtrij kunnen aanmaken en berichten kunnen publiceren en consumeren. Gebruik voor een externe server passende credentials en indien nodig een `amqps://`-verbinding.

Het indienende script en de worker moeten dezelfde taakmap en uitvoermap kunnen lezen en schrijven, onder dezelfde absolute paden. Standaard is de taakmap `pdf_tasks` in de huidige werkmap; geef bij verschillende werkmappen op beide plaatsen hetzelfde absolute pad op met `--task-dir`. Gebruik per RabbitMQ-vhost één gedeelde taakmap: alle workers gebruiken dezelfde wachtrij.

### Ollama (Lokale LLM)

Compose start ook Ollama, bereikbaar op `http://localhost:11434`. Stop een eventuele bestaande Ollama op de host voordat je Compose start, zodat de poort beschikbaar is. GPU-toegang is niet geconfigureerd; Ollama gebruikt de CPU. Download vervolgens een model in de container:

```bash
# Voor beter evenwicht tussen snelheid en kwaliteit
docker compose exec ollama ollama pull mistral

# Of andere opties:
docker compose exec ollama ollama pull llama2
docker compose exec ollama ollama pull neural-chat
docker compose exec ollama ollama pull dolphin-mixtral
docker compose exec ollama ollama pull qwen
```

De modellen worden in een afzonderlijk Docker-volume bewaard en worden niet automatisch overgenomen van een bestaande Ollama-installatie op de host. Het downloaden kan lang duren, afhankelijk van de internetsnelheid.

## Gebruik

### Basis gebruik:

Start in een terminal de worker:

```bash
python pdf_queue.py --task-dir pdf_tasks
```

Gebruik bijvoorbeeld `--consumers 4` om vier consumers parallel te starten. De standaard is één consumer; elke consumer verwerkt één pagina tegelijk. De daadwerkelijke versnelling hangt af van Ollama en de beschikbare hardware. De nieuwe wachtrij `pdf_translation_pages_parallel` staat los van de bestaande `pdf_translation_pages`: bestaande berichten worden niet automatisch overgezet. Laat bestaande workers de oude wachtrij afhandelen voordat je ze stopt; nieuwe workers en nieuwe indieningen gebruiken alleen de nieuwe wachtrij.

Begin bij CPU-gebruik met 1 of 2 consumers: meer gelijktijdige aanvragen kunnen
bij Ollama wachten en een timeout veroorzaken. De worker ontvangt de vertaling
als stream en wacht standaard maximaal 3600 seconden zonder gegevens. Pas dit
indien nodig aan, bijvoorbeeld met `--read-timeout 7200` (seconden).

Plaats in een andere terminal de pagina's in de wachtrij:

```bash
python translate_pdf.py input.pdf --task-dir pdf_tasks
```

Het script toont een taak-ID en keert terug zodra de pagina's zijn geplaatst.
De worker verwerkt één pagina tegelijk en maakt na voltooiing
`input_translated.pdf` in dezelfde map. De uitvoer is dus nog niet beschikbaar
wanneer het indienende script terugkeert.

### Eén PDF met meerdere modellen

Installeer beide modellen in Ollama en herstart alle bestaande workers met de
nieuwe code. Start ten minste twee consumers en dien de PDF in:

```bash
docker compose exec ollama ollama pull mistral
docker compose exec ollama ollama pull qwen
python pdf_queue.py --task-dir pdf_tasks --consumers 2
```

In een andere terminal:

```bash
python translate_pdf.py input.pdf --task-dir pdf_tasks --models mistral qwen
```

Elke pagina gaat naar het eerst beschikbare opgegeven model; de resultaten komen
in paginavolgorde in één PDF. Meer dan twee modellen zijn mogelijk. Ook
`translate_pdf_batch.py` ondersteunt `--models mistral qwen`. De oude optie
`--model` blijft beschikbaar voor één model en kan niet met `--models` worden
gecombineerd.

De workers reserveren per Ollama-URL en model één plek voor taken met meerdere
modellen. Deze reserveringen gelden alleen voor workers die dezelfde taakmap en
dezelfde Ollama-URL gebruiken; externe aanvragen en taken met één model tellen
niet mee. Ollama bepaalt zelf of de modellen daadwerkelijk tegelijk in het
beschikbare geheugen passen. Op een CPU kan dit langzamer zijn en de vertaalstijl
kan tussen pagina's verschillen. Een mislukte pagina wordt opnieuw aangeboden en
kan dan door een ander beschikbaar model worden verwerkt. Verwijder de map
`pdf_tasks/.model-locks` niet terwijl workers actief zijn.

### Geavanceerde opties:

```bash
# Opgeven uitvoerpad
python translate_pdf.py input.pdf -o output.pdf

# Ander Ollama model gebruiken
python translate_pdf.py input.pdf -m llama2

# Custom Ollama API URL (als deze niet standaard draait)
python translate_pdf.py input.pdf -u http://192.168.1.100:11434/api/generate

# Alle opties combineren
python translate_pdf.py input.pdf -o output.pdf -m neural-chat -u http://localhost:11434/api/generate
```

### Opties:

| Optie | Korte vorm | Beschrijving | Standaard |
|-------|-----------|-------------|----------|
| `--output` | `-o` | Pad naar het uitvoer-PDF-bestand | `input_translated.pdf` |
| `--model` | `-m` | Ollama model naam | `mistral` |
| `--models` | | Ten minste twee modellen voor dezelfde PDF | |
| `--url` | `-u` | Ollama API URL | `http://localhost:11434/api/generate` |
| `--rabbitmq-url` | | RabbitMQ-verbindings-URL, ook beschikbaar bij de worker | `amqp://guest:guest@localhost:5672/%2F` |
| `--task-dir` | | Gedeelde taakmap, ook beschikbaar bij de worker | `pdf_tasks` |

## Voorbeelden

### Voorbeeld 1: Eenvoudige vertaling

```bash
python translate_pdf.py document_in_french.pdf
# Output: document_in_french_translated.pdf
```

### Voorbeeld 2: Spaans document met aangepast model

```bash
python translate_pdf.py documento_espanol.pdf -m llama2
# Output: documento_espanol_translated.pdf (gebruikt llama2 model)
```

### Voorbeeld 3: Volledig geconfigureerd

```bash
python translate_pdf.py old_chinese_text.pdf \
  -o english_translation.pdf \
  -m neural-chat \
  -u http://localhost:11434/api/generate
```

## How het werkt

1. **Tekst Extractie**: Het script extraheert alle tekst uit het PDF-bestand pagina voor pagina
2. **Wachtrij**: Elke pagina krijgt een bericht met taak-ID en paginanummer
3. **Vertaling**: Iedere consumer verwerkt één bericht tegelijk; Engelse pagina's blijven ongewijzigd
4. **PDF Generatie**: Zodra alle paginaresultaten aanwezig zijn, maakt de worker in paginavolgorde één PDF

### Status en fouten

In `pdf_tasks/<taak-ID>/` staan de taakgegevens en de afzonderlijke resultaten.
Een mislukte paginavertaling wordt achteraan in de wachtrij geplaatst en krijgt
maximaal drie pogingen in totaal. Daarna worden de andere pagina's verder
verwerkt en wordt een PDF met alleen de geslaagde pagina's gemaakt, in de
oorspronkelijke volgorde. Als alle pagina's mislukken, bevat de PDF geen pagina's.
De worker meldt de mislukte paginanummers; `completed.json` bevat onder
`failed_pages` per mislukte pagina het nummer, het aantal pogingen en de fout.
Een lege lijst betekent dat alle pagina's zijn geslaagd.

`failed.json` meldt fouten die de hele taak verhinderen, zoals een mislukte
indiening of PDF-generatie. Een al bestaand uitvoerbestand blijft in dat geval
staan. Als het opnieuw plaatsen van een bericht mislukt, stopt de worker zonder
het oorspronkelijke bericht te bevestigen; na herstel kan RabbitMQ het opnieuw
aanbieden. Herstart alle workers na het aanpassen van de code. Eerdere
mislukte taken worden niet automatisch hervat; dien die opnieuw in. Bij een
onderbroken indiening zonder statusbestand moet het document ook opnieuw worden
ingediend.

De pagina-inhoud staat in RabbitMQ-berichten en in de taakmap. Beveilig beide en verwijder afgeronde taakmappen wanneer ze niet meer nodig zijn. De worker schakelt RabbitMQ-heartbeats uit tijdens blokkerende LLM-aanroepen. Alle consumers moeten dezelfde taakmap gebruiken op een bestandssysteem dat bestandsvergrendeling tussen de betrokken processen en computers ondersteunt.

De Compose-configuratie stelt `consumer_timeout` in op 4 uur. Deze timeout
moet groter zijn dan de totale wachttijd en verwerking van één bericht. Bij een
andere RabbitMQ-server moet je deze instelling daar zelf controleren. Voer
`docker compose up -d --wait` uit om de wijziging toe te passen op een bestaande
container.

## Troubleshooting

### Fout: "Cannot connect to local LLM"

**Oorzaak**: Ollama is niet gestart of draait niet op de verwachte poort.

**Oplossing**:
1. Controleer of Docker Desktop draait en `docker compose up -d --wait` is geslaagd
2. Controleer `docker compose ps` en `docker compose logs ollama`
3. Controleer of http://localhost:11434 bereikbaar is

### Fout: "Model not found"

**Oorzaak**: Het opgegeven model is niet gedownload.

**Oplossing**:
```bash
docker compose exec ollama ollama pull mistral
# Of het model dat u wilt gebruiken
```

### Langzame vertaling

**Oorzaak**: Dit kan normaal zijn, vooral voor grote documenten of op minder krachtige hardware.

**Tips**:
- Gebruik een sneller model zoals `mistral` in plaats van `llama2`
- Zorg dat uw systeem voldoende RAM beschikbaar heeft (aanbevolen: 8GB+)
- Sluit andere toepassingen af om systeemresources vrij te maken

### Fout: "Read timed out"

Ollama heeft te lang geen gegevens verstuurd, bijvoorbeeld doordat veel consumers
op dezelfde CPU wachten. Gebruik minder consumers of verhoog `--read-timeout`.
Een pagina wordt maximaal drie keer geprobeerd; controleer `completed.json`
voor pagina's die niet zijn geslaagd.

### Vertaling van slechte kwaliteit

**Tips**:
- Probeer een ander model (bijv. `neural-chat`, `dolphin-mixtral`)
- Zorg dat het originele PDF goed leesbaar is
- Voor technische documenten kan `mistral` beter presteren

## Ondersteunde talen

Dit script kan PDF's van elke taal naar het Engels vertalen die door de gekozen LLM wordt ondersteund. Veel ondersteunde talen zijn:
- Frans, Duits, Spaans, Italiaans, Nederlands, Pools
- Russisch, Chinees (Mandarijn), Japans, Koreaans
- Arabisch, Hebreeuws, Hindi
- En nog veel meer...

## Systeemvereisten

- **RAM**: Minimaal 4GB (aanbevolen 8GB of meer voor grotere modellen)
- **Schijfruimte**: 5-10GB voor modellen (afhankelijk van gekozen model)
- **Internet**: Nodig voor het downloaden van modellen en de containerimages
- **Python**: 3.7 of hoger

## Model aanbevelingen

| Model | Snelheid | Kwaliteit | Geheugen | Beste voor |
|-------|----------|-----------|----------|-----------|
| mistral | ⭐⭐⭐⭐ | ⭐⭐⭐⭐ | 4GB | Algemeen gebruik, goed evenwicht |
| neural-chat | ⭐⭐⭐⭐ | ⭐⭐⭐ | 4GB | Conversatie, duidelijke output |
| llama2 | ⭐⭐⭐ | ⭐⭐⭐⭐ | 7GB | Hoge kwaliteit, langzamer |
| dolphin-mixtral | ⭐⭐⭐ | ⭐⭐⭐⭐⭐ | 26GB | Beste kwaliteit, vereist veel resources |
| qwen | ⭐⭐⭐⭐ | ⭐⭐⭐⭐ | 9GB | Meertalig, goed voor niet-English teksten |

## Licentie

Dit script is vrij te gebruiken en te modificeren.

## Opmerkingen

- **Privacy**: Documenten worden naar de geconfigureerde RabbitMQ-server en gedeelde taakmap verstuurd; gebruik lokale of vertrouwde systemen
- **Geen internetverbinding nodig**: Na het downloaden van het model en de containerimages kunt u offline werken
- **Geen API-sleutels nodig**: Geen kosten, geen externe services

## Veelgestelde vragen

**V: Kan ik het script gebruiken op macOS/Linux?**
A: Ja! Het script werkt op alle platforms waar Python en Ollama beschikbaar zijn.

**V: Hoe veel opslagruimte heb ik nodig?**
A: Dit hangt af van het model. `mistral` heeft ongeveer 4GB nodig, `llama2` ongeveer 7GB.

**V: Kan ik meerdere PDF's tegelijk vertalen?**
A: Momenteel verwerkt het script één bestand tegelijk. U kunt echter een bash/PowerShell-script maken voor batch-verwerking.

**V: Hoe kan ik de vertaalkwaliteit verbeteren?**
A: Probeer een ander model of zorg dat uw originele PDF goed leesbaar is (geen gescande afbeeldingen).
