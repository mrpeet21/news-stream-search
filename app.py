from statistics import median
import pandas as pd
import streamlit as st

from news_stream.config import Settings
from news_stream.embedding import Embedder
from news_stream.kafka_io import consumer_lag, publish_documents
from news_stream.schema import News
from news_stream.storage import SearchStore

st.set_page_config(page_title='Поток новостей', page_icon='📰', layout='wide')
settings = Settings.from_env()


@st.cache_resource
def get_store():
    return SearchStore.connect(settings)


@st.cache_resource
def get_model():
    model = Embedder(settings)
    get_store().ensure(model.dimension)
    return model


@st.cache_data(ttl=8)
def get_lag():
    return consumer_lag(settings)


st.title('Поток новостей')
st.caption('Новости поступают в поток, появляются в ленте и становятся доступны для поиска по смыслу.')


@st.fragment(run_every='5s')
def status():
    try:
        store = get_store()
        rows = store.latest(20)
        latencies = [row['latency_ms'] for row in rows if 'latency_ms' in row]
        first, second, third, fourth = st.columns(4)
        first.metric('Документов в индексе', store.count())
        second.metric('Обновлено за минуту', store.count(updated_seconds=60))
        third.metric('Задержка последних 20, мс', round(median(latencies)) if latencies else '—')
        try:
            fourth.metric('Ожидает обработки', sum(row['lag'] for row in get_lag()))
        except Exception:
            fourth.metric('Ожидает обработки', '—')
    except Exception:
        st.info('Хранилище ещё запускается. Показатели обновятся автоматически.')


status()
search_tab, feed_tab, add_tab = st.tabs(['Поиск по смыслу', 'Последние новости', 'Добавить новость'])

with search_tab:
    with st.form('search'):
        query = st.text_input('Что найти?', value='повышение стоимости продуктов', max_chars=500)
        category = st.selectbox('Рубрика', ['Все', 'science', 'style', 'culture', 'life', 'economics', 'business', 'travel', 'forces', 'media', 'sport', 'other'])
        limit = st.slider('Количество результатов', 1, 15, 5)
        submitted = st.form_submit_button('Найти', type='primary')
    st.caption('Оценка сходства — cosine similarity, а не вероятность правильного ответа.')
    if submitted:
        if not query.strip():
            st.warning('Введите поисковый запрос.')
        else:
            try:
                if not get_store().count():
                    st.info('В индексе пока нет новостей. Добавьте новость или запустите воспроизведение набора данных.')
                else:
                    with st.spinner('Ищу подходящие новости…'):
                        vector = get_model().encode([query])[0]
                        hits = get_store().search(vector, limit, None if category == 'Все' else category)
                    for hit in hits:
                        with st.container(border=True):
                            st.subheader(hit['title'])
                            st.caption(f"{hit['category']} · сходство {hit['score']:.3f}")
                            st.write(hit['text'][:600])
                            with st.expander('Полный текст'):
                                st.text(hit['text'])
                    if not hits:
                        st.info('В выбранной рубрике пока нет документов.')
            except Exception as error:
                st.error(f'Поиск пока недоступен: {error}')


@st.fragment(run_every='5s')
def feed():
    try:
        rows = get_store().latest(30)
        if not rows:
            st.info('Новые документы появятся здесь автоматически.')
            return
        data = pd.DataFrame(rows)
        columns = ['processed_at', 'category', 'title', 'worker_id', 'latency_ms']
        st.dataframe(
            data[columns].rename(columns={
                'processed_at': 'Обработано (UTC)', 'category': 'Рубрика',
                'title': 'Заголовок', 'worker_id': 'Обработчик', 'latency_ms': 'Задержка, мс',
            }), hide_index=True, use_container_width=True,
        )
        st.caption('При повторной доставке документ обновляется по своему ID и не создаёт копию в индексе.')
    except Exception:
        st.info('Лента пока недоступна. Проверяю подключение автоматически.')


with feed_tab:
    feed()

with add_tab:
    st.write('Отправьте свой пример в поток и затем найдите его по смыслу.')
    with st.form('add'):
        title = st.text_input('Заголовок', max_chars=500)
        text = st.text_area('Текст новости', max_chars=10_000)
        rubric = st.selectbox('Рубрика новости', ['science', 'culture', 'economics', 'sport', 'life', 'travel', 'other'])
        send = st.form_submit_button('Отправить в поток')
    if send:
        try:
            if not title.strip():
                raise ValueError('Заполните заголовок')
            document = News.from_dict({'title': title, 'text': text, 'category': rubric})
            publish_documents(settings, [document], run_id='web-ui')
            st.success('Новость принята в поток. Через несколько секунд она появится в ленте.')
        except Exception as error:
            st.error(f'Не удалось отправить новость: {error}')
