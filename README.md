## Запуск

```
docker compose up -d
pip install -r requirements.txt
```

В разных терминалах запустить:
Producer

```
python src/producer.py --sensors 20 --interval 0.5 --anomaly-rate 0.02
```

Consumer

```
python src/consumer.py --batch-size 200 --flush-interval 2
```

UI

```
streamlit run streamlit_app.py
```
