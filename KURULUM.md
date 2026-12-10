# Z-Skor Telegram Alarm Botu – Kurulum

Bu bot, TradingView'daki **Uptrick: Universal Z-Score Valuation** indikatörünü varsayılan ayarlarıyla hesaplar. Grafikte **Up** (AL) ya da **Down** (SAT) etiketi çıktığında Telegram'dan sana mesaj atar. GitHub'ın ücretsiz sunucularında çalışır, bu yüzden bilgisayarının açık kalması gerekmez.

---

## 1. Telegram botunu aç (5 dk)

1. Telegram'da **@BotFather**'ı bul ve `/newbot` yaz.
2. Bota bir isim ver, sonra sonu `bot` ile biten bir kullanıcı adı ver (örn. `benim_zskor_bot`).
3. BotFather sana bir **token** verecek. Şuna benzer: `7123456789:AAH...` Bunu bir yere kaydet.
4. Yeni açtığın botu Telegram'da bul ve ona **/start** yaz. Bu adım şart, yoksa bot sana mesaj atamaz.
5. Tarayıcıda şu adresi aç (`TOKEN` yerine kendi token'ını yaz):
   `https://api.telegram.org/botTOKEN/getUpdates`
   Sayfada `"chat":{"id":123456789` gibi bir kısım göreceksin. Bu sayı senin **chat ID**'n.
   (Sayfa boş görünürse bota tekrar bir mesaj yazıp sayfayı yenile.)

## 2. GitHub'a yükle (10 dk)

1. https://github.com adresinden ücretsiz bir hesap aç.
2. Sağ üstteki **+** işaretinden **New repository**'yi seç. İsim olarak örneğin `zscore-bot` yaz.
   **Public** seçmeni öneririm: public repolarda GitHub Actions süresi sınırsız ve ücretsiz. Token'ın gizli kalır, çünkü bir sonraki adımda "Secrets" bölümüne kaydedilecek.
3. Repo açılınca **uploading an existing file** bağlantısına tıkla ve şu dosyaları sürükle:
   `zscore_bot.py`, `requirements.txt`, `state.json`, `KURULUM.md`
   Ardından **Commit changes**'e bas.
4. Workflow dosyası gizli bir klasörde durduğu için onu elle oluşturman gerekiyor:
   - **Add file** menüsünden **Create new file**'ı seç.
   - Dosya adı kutusuna tam olarak şunu yaz: `.github/workflows/zscore.yml`
   - `zscore.yml` dosyasının içeriğini kopyalayıp yapıştır ve **Commit changes**'e bas.

## 3. Token ve chat ID'yi gizli olarak ekle

Repo sayfasında sırasıyla **Settings → Secrets and variables → Actions → New repository secret** yolunu izle ve iki secret ekle:

| Name | Secret |
|---|---|
| `TELEGRAM_TOKEN` | BotFather'ın verdiği token |
| `TELEGRAM_CHAT_ID` | getUpdates sayfasındaki sayı |

## 4. Test et

1. Repo sayfasında **Actions** sekmesine gir. Workflow'ları etkinleştirmek isteyip istemediğini sorarsa onayla.
2. Soldan **Z-Skor Alarm**'ı seç, sonra **Run workflow**'a tıkla, `test` kutusuna `true` yaz ve **Run workflow**'a bas.
3. 1-2 dakika içinde Telegram'a **"✅ Z-Skor botu çalışıyor"** mesajı ve her sembolün güncel Z-Skor değeri gelmeli.
4. Telegram'daki Z-Skor değerlerini, TradingView'daki tablonun **Average** satırıyla karşılaştır. Aynı sembol, aynı zaman dilimi ve kapanmış son mum için değerler çok yakın olmalı.

Test başarılı olduysa başka bir şey yapmana gerek yok. Bot artık her saat kendiliğinden çalışır ve sadece yeni sinyal oluştuğunda mesaj atar.

---

## Takip edilen pariteler

TradingView listendeki 26 enstrüman bot içinde tanımlı. DE30 ve GER40 aynı endeks olduğu için tek bir kayıt olarak, GER40 adıyla tutuluyor. Zaman dilimleri: **15m, 1h, 4h, 7h**.

| TradingView | Botun kullandığı veri |
|---|---|
| Forex pariteleri (EURUSD, GBPCHF...) | Yahoo spot kur (`EURUSD=X`) |
| XAUUSD / XAGUSD / USOIL | COMEX/NYMEX vadelileri (`GC=F`, `SI=F`, `CL=F`) |
| NAS100 / SP500 | Vadeliler (`NQ=F`, `ES=F`) |
| GER40, FRA40, JPN225, AUS200, SWI20 | Nakit endeksler (`^GDAXI`, `^FCHI`, `^N225`, `^AXJO`, `^SSMI`) |
| USDX | `DX-Y.NYB` |
| BTCUSD | `BTC-USD` |
| XAUTRYG | Ons altın × USD/TRY ÷ 31,1 ile hesaplanıyor |

**Değerler TradingView'dakinden biraz farklı olabilir.** TradingView'daki CFD'ler, örneğin OANDA'nın XAUUSD'si, farklı bir kaynaktan geliyor. Yahoo forex ve endeks verisinde hacim olmadığı için VWAP bileşeni de yaklaşık hesaplanıyor. 4h ve 7h mumlar 1 saatliklerden, her günün ilk mumundan başlayarak oluşturuluyor. Kurulumdan sonra birkaç pariteyi TradingView'daki **Average** değeriyle karşılaştır.

## Ayarları değiştirmek

GitHub'da `zscore_bot.py` dosyasını aç, kalem simgesine tıkla, en üstteki **AYARLAR** bölümünü düzenle ve kaydet.

- **Parite çıkarmak için:** İlgili satırı sil.
- **Parite eklemek için:** Yeni bir satır ekle. Örneğin `"ETHUSD": "yahoo:ETH-USD",` ya da BIST için `"THYAO": "yahoo:THYAO.IS",`
- **Zaman dilimi:** `TIMEFRAMES = ["15m", "1h", "4h", "7h"]` satırından istediklerini sil ya da ekle.
- **15m'yi kaldırırsan:** `.github/workflows/zscore.yml` dosyasındaki `cron` satırını saatte bire düşürebilirsin. Açıklaması dosyanın içinde.

## Bilmen gerekenler

- **Repo mutlaka public olmalı.** Bot 15 dakikada bir çalışıyor, bu da ayda yaklaşık 2.900 çalışma demek. Private repolarda ücretsiz kota buna yetmez. Public repolarda süre sınırsız.
- Sinyal **mum kapandıktan yaklaşık 15-30 dakika sonra** gelir. Bunun iki sebebi var: Yahoo'daki vadeli verileri ~10 dakika gecikmeli geliyor, bot da yanlış sinyal vermemek için bekliyor. Ayrıca GitHub'ın zamanlayıcısı da gecikebilir. Yani anlık alarm değil. 15 dakikalık grafikte bu gecikme önemli olabilir.
- İlk çalıştırmada eski sinyaller gönderilmez, sadece bundan sonra oluşanlar gönderilir.
- 26 parite × 4 zaman dilimi olduğu için 15m'de günde çok sayıda mesaj gelebilir.
- `state.json` dosyası, aynı sinyalin iki kez gönderilmesini engeller. Bot bu dosyayı kendisi günceller, sen dokunma.
- Bu bot yatırım tavsiyesi vermez. Sadece indikatör sinyalini sana iletir.
