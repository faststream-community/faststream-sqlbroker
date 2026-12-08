1. Ensure parameter descriptions in SqlBrokerRegistrator.subscriber and SqlBrokerRoute.__init__ docstrings are in sync with the ones in tutorial.md (#### Subscriber parameters and #### Batch-only subscriber parameters) except that they should not mention defaults.
2. Ensure the parameter order of SqlBrokerRegistrator.subscriber is reflected in SqlBrokerRoute.__init__, create_subscriber, SqlBrokerSubscriberConfig, and tutorial.md. For example, ack_policy precedes fetch_size.
3. Run tests with -n auto, but be prepared for flakiness.
4. Use instructions in AGENTS.local.md if present.
5. Do not use single letter or abbreviated names unless in common exceptions.
6. Add a docstring or comment only to explain something the code itself does not make clear.
