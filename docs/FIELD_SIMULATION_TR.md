# Yerel Modbus TCP ve Siemens S7 pilotu

Mevcut varsayılan kaynak OPC UA olarak kalır. Yeni okuyucular Gateway kaynak kodunda yerel deneme içindir. Kurulu üretim EXE profili ve güvenli OPC UA ayarları değişmez. Bu testler gerçek PLC uyumluluğu veya güvenlik sertifikasyonu sağlamaz.

Ayrı Python ortamında projenin normal test bağımlılıklarına ek olarak `python -m pip install -r gateway/requirements-field.txt` çalıştırın. Ardından `python -m pytest tests/test_field_reader.py -q` çalıştırın. Testler yerel yüksek portları kendileri seçer, sunucuyu başlatıp durdurur ve geçici SQLite kuyruğunu okur. İnternet, fiziksel PLC ve bulut hesabı gerekmez.

Yalıtılmış test yapılandırmasında `input_protocol` için `modbus_tcp` veya `s7`, `source` için `simulation` ve `endpoint` için yalnızca `tcp://127.0.0.1:PORT` kullanılır. Başka adresler, düşük portlar ve güvenli üretim profili reddedilir. Tek kaynak / bağlantı kullanılır. Taşıma katmanındaki HTTP veya MQTT seçimi bundan bağımsızdır.

- Modbus TCP örnek etiketi `{"name":"temperature_actual","read_only":true,"type":"float32","unit":1,"address":0}`. Sıfır tabanlı holding register, yüksek kelime önce.
- S7 örnek etiketi `{"name":"temperature_actual","read_only":true,"type":"float32","db":1,"address":0}`. Klasik S7 DB bayt ofseti, varsayılan rack 0, slot 1. Bu değerler simülatöre aittir.
- Sayısal veri biçimleri float32, uint16, int16, uint32, int32. İsteğe bağlı scale ve offset uygulanır. bool alanlarında bit sıra numarası en düşük bitten başlar.
- Zaman damgası Gateway okuma zamanıdır. Eksik yanıt bağlantı hatasına dönüşür. Başarısız cihaz okuması kuyruğa ölçüm yazmaz. Eski izleme sözleşmesindeki OPC UA sayaç adları korunmuştur.
