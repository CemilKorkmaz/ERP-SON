# Phase 5.1 — Aday Supabase projesi (salt okunur)

Her fabrika icin ayri Supabase projesi kullanilabilir. Bu tasarimda her
bagimsiz ERP kurulumu kendi PostgreSQL ve Auth projesi ile calisacak.
Gateway EXE sadece o fabrikanin HTTPS ERP API'sine ve kendine ait Gateway
token'ina erisir; Supabase secret key veya PostgreSQL parolasi almaz.

Bu adim mevcut kurulumdaki ortam degiskenlerini, aktif Supabase projesini,
veritabanini, frontend derlemesini, GitHub secrets/variables degerlerini
veya cloud preflight scriptinin mevcut proje korumasini DEGISTIRMEZ.

## Aday proje ekranini acma

Guvenilir ERP yonetim bilgisayarinda veya masaustu ortami olan sunucuda,
repository kokunden, mevcut Python 3.11+ sanal ortaminda:

    python -m pip install -r backend/requirements.txt
    python -m backend.scripts.supabase_candidate_ui

Tkinter gereklidir (Linux'ta Python/Tk paketi gerekebilir). Bu ekran yerel
masaustu uygulamasidir; web endpoint'i veya Gateway paketinin parcasi degildir.
Yeni proje icin Supabase Dashboard'dan:

- Proje ref ve varsayilan https://<ref>.supabase.co URL'si.
- API Keys: sb_publishable_ ve sb_secret_ anahtarlari (legacy anahtarlar bu
  aday ekraninda kabul edilmez; mevcut ERP anahtarlari etkilenmez).
- Connect ekranindan direct veya shared session pooler host, port 5432.
  Veritabani adi postgres; ayrilmis erp_runtime rolu.
  Direct: erp_runtime; pooler: erp_runtime.<ref>.
  PostgreSQL parolasi URL-encoded olmalidir.
- Projeden indirilen guvenilir SSL CA sertifikasi (mutlak yerel dosya yolu).

Bu asamada yeni projede erp_runtime rolu onceden guvenli olarak hazirlanmis
olmalidir. Yeni bos projeyi otomatik hazirlama/migration/rol kurulumu sonraki
asamada yapilacaktir. Postgres superuser veya service_role veritabani
baglantisi runtime olarak kabul edilmez.

## Yapilan kontroller

Proje/host/rol uyumu ve anahtar turleri ag erisiminden once denetlenir.
HTTPS GET ile Auth settings, asimetrik JWKS envanteri ve server secret ile
admin listeleme yetkisi kontrol edilir. En fazla bir kullanici satiri okunur,
kullanici verisi raporlanmaz veya saklanmaz. API isteginde yonlendirme ve
ortam proxy'leri kapali. PostgreSQL baglantisi verify-full CA dogrulamasi,
salt okunur transaction, kisa timeout ve sabit SQL sorgulari kullanir.
Beklenen 29 uygulama tablosu, migration revizyonu, RLS etkinligi, runtime
sahiplik ve SELECT/sequence izinleri kontrol edilir. Bu bir on kontrol;
tam RLS politika/rol yetki denetimi, JWT imza/login testi, gercek yazma
ve tenant izolasyonu kabul testi yerine gecmez.

Alanlar maskeli ve sadece bellek icindedir; kontrol baslayinca temizlenir.
Secret/DSN/anahtar veya hata govdeleri rapora yazilmaz. Bu surum aday
kimlik bilgilerini diske, GitHub'a veya mevcut .env dosyasina kaydetmez.
Gizli kasa ve ayri deployment profile olusturma, kontrollu migration,
Auth/ERP ilk yonetici kurulumu, rollback/cutover sonraki asamalardir.

## Test

    python -m pytest backend/tests/test_supabase_candidate.py -q

Testler sentetik degerler ve mock API/DB kullanir; gercek Supabase erisimi
yapilmaz. Aday proje dogrulama ekrani mevcut ERP'nin calismasini durdurmaz.
