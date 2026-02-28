from textblob import TextBlob 

def analyze_sentiment(text):
    """
    Analyzes the sentiment of a text using TextBlob.
    Returns: 'Positive', 'Negative', or 'Neutral'
    """
    if not text:
        return 'Neutral'
        
    analysis = TextBlob(text)
    # TextBlob works best for English. For mixed/French content in PREMIER LEAGUE, 
    # we might need translation or a specific model later.
    # For now, we assume english or basic words, or we can add basic French support.
    
    # English Football Context (Premier League)
    text_lower = text.lower()
    
    positive_keywords = [
        'goal', 'gol', 'scored', 'score', 'scoring', 'assist', 'mo salah', 'skiller', 'skills', 'baller',
        'what a goal', 'screamer', 'banger', 'header', 'power shot', 'oh my god', 'oh my gosh',
        'win', 'winning', 'lead', 'leading', 'ahead', 'th best', 'god player', 'arni slot', 'la la la la la',
        'dominating', 'control', 'clean sheet', 'god takle', 'wow', 'gg', 'alison', 'szobozlai',
        'great', 'amazing', 'brilliant', 'fantastic', 'excellent', 'golden boy', 'on fire',
        'world class', 'top class', 'class', 'unreal', 'insane', 
        'come on', 'cmon', "let's go", 'vamos', 'well played', 
        'nice one', 'love this team', 'proud', 'respect', 'reds', 'never walk alone', 'wirtz', 'ekitike', 'virgil',
        '🔥', '💪', '⚽', '👏', '😍'
    ]

    negative_keywords = [
        # Goals conceded / mistakes
        'concede', 'conceded', 'own goal', 'error', 'mistake',
        'howler', 'blunder',

        # Match situation
        'lose', 'losing', 'loser', 'bottled',
        'dominated', 'struggling', 'collapse',

        # Performance criticism
        'bad', 'terrible', 'awful', 'poor', 'useless',
        'trash', 'rubbish', 'pathetic',
        'disaster', 'embarrassing', 'shambles',

        # Ref / VAR anger
        'ref', 'referee', 'var', 'robbed', 'cheated',
        'corrupt', 'joke decision',

        # Fan frustration
        'pain', 'hate this', 'so bad', 'wake up',
        'sack', 'bench him',

        # Emojis
        '😡', '🤬', '💩', '👎'
    ]

    # Check for keywords
    pos_count = sum(1 for k in positive_keywords if k in text_lower)
    neg_count = sum(1 for k in negative_keywords if k in text_lower)

    if pos_count > neg_count:
        return 'Positive'
        
    if neg_count > pos_count:
        return 'Negative'

    polarity = analysis.sentiment.polarity
    
    if polarity > 0.1:
        return 'Positive'
    elif polarity < -0.1:
        return 'Negative'
    else:
        return 'Neutral'
