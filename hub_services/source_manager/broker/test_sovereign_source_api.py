"""Sovereign ratings: scores and outlooks.    python -m pytest hub_services/source_manager/broker/test_sovereign_source_api.py -q"""
from hub_services.source_manager.broker.sovereign_source_api import outlook, score, slug


def test_scores():
    assert score('sp', 'AAA') == 21 and score('sp', 'AA+') == 20 and score('fitch', 'BBB-') == 12
    assert score('moodys', 'Aaa') == 21 and score('moodys', 'Aa1') == 20 and score('moodys', 'Baa3') == 12
    assert score('sp', 'SD') == 0


def test_outlook_and_names():
    assert outlook('Positive') == 1 and outlook('Negative') == -1 and outlook('Stable') == 0
    assert slug('United States') == 'United_States' and slug("Côte d'Ivoire").startswith('C')
