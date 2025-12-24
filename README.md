<img width="1919" height="894" alt="image" src="https://github.com/user-attachments/assets/21957b9c-3ebc-46d0-a0aa-97b0430c5762" />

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
