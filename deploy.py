from prefect import flow

if __name__ == "__main__":
    
    flow.from_source(
        source=".",
        entrypoint="calango_agro.py:pipeline_seguro_parametrico",
    ).deploy(
        name="calango_agro_seguro_parametrico",
        work_pool_name="calango_work_pool",
        cron="0 06 * * *", #todo dia as 22:00
    )

    flow.from_source(
            source=".",
            entrypoint="indenizacao.py:pipeline_indenizacao",
        ).deploy(
            name="calango_agro_seguro_indenizacao",
            work_pool_name="calango_work_pool"
        )