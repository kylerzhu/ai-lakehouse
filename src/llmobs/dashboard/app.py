"""看板入口：make dashboard，然后打开 http://localhost:8501"""

import streamlit as st

from llmobs.dashboard import pages

st.set_page_config(page_title="LLM 调用观测", layout="wide")
st.navigation(
    [
        st.Page(pages.cost, title="成本", url_path="cost", default=True),
        st.Page(pages.tasks, title="任务", url_path="tasks"),
        st.Page(pages.latency, title="延迟", url_path="latency"),
        st.Page(pages.alerts, title="告警", url_path="alerts"),
        st.Page(pages.evaluation, title="评测", url_path="eval"),
    ]
).run()
