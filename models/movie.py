from dataclasses import dataclass, field
from typing import Dict


@dataclass
class Movie:
    """
    Represents a movie in the catalog.

    Attributes:
        movie_id:  Unique numeric identifier for the movie.
        title:     Display title of the movie.
        genre:     Primary genre classification.
        language:  Original language (ISO 639-1 code).
        year:      Release year.
        rating:    Content rating (e.g., PG-13, R).
    """
    movie_id: int
    title: str
    genre: str
    language: str
    year: int
    rating: str

    def to_dict(self) -> dict:
        """Serialize to dict for embedding in Kafka event payloads."""
        return {
            "movieId":  self.movie_id,
            "title":    self.title,
            "genre":    self.genre,
            "language": self.language,
            "year":     self.year,
            "rating":   self.rating,
        }


# In-memory movie database — 100 movies across diverse genres and languages.
MOVIES_DB: Dict[int, Movie] = {
    1:   Movie(1,  "Stranger Things: The Movie",      "Sci-Fi",     "EN", 2024, "TV-14"),
    2:   Movie(2,  "Squid Game",                       "Thriller",   "KO", 2021, "TV-MA"),
    3:   Movie(3,  "Money Heist",                      "Crime",      "ES", 2017, "TV-MA"),
    4:   Movie(4,  "Dark",                             "Mystery",    "DE", 2017, "TV-MA"),
    5:   Movie(5,  "The Witcher",                      "Fantasy",    "EN", 2019, "TV-MA"),
    6:   Movie(6,  "Ozark",                            "Drama",      "EN", 2017, "TV-MA"),
    7:   Movie(7,  "Narcos",                           "Crime",      "EN", 2015, "TV-MA"),
    8:   Movie(8,  "BoJack Horseman",                  "Animation",  "EN", 2014, "TV-MA"),
    9:   Movie(9,  "The Crown",                        "Drama",      "EN", 2016, "TV-MA"),
    10:  Movie(10, "Bridgerton",                       "Romance",    "EN", 2020, "TV-MA"),
    11:  Movie(11, "Lupin",                            "Thriller",   "FR", 2021, "TV-14"),
    12:  Movie(12, "Elite",                            "Drama",      "ES", 2018, "TV-MA"),
    13:  Movie(13, "Sacred Games",                     "Thriller",   "HI", 2018, "TV-MA"),
    14:  Movie(14, "Mindhunter",                       "Crime",      "EN", 2017, "TV-MA"),
    15:  Movie(15, "The Umbrella Academy",             "Superhero",  "EN", 2019, "TV-14"),
    16:  Movie(16, "Peaky Blinders",                   "Crime",      "EN", 2013, "TV-MA"),
    17:  Movie(17, "Black Mirror",                     "Sci-Fi",     "EN", 2011, "TV-MA"),
    18:  Movie(18, "House of Cards",                   "Drama",      "EN", 2013, "TV-MA"),
    19:  Movie(19, "Altered Carbon",                   "Sci-Fi",     "EN", 2018, "TV-MA"),
    20:  Movie(20, "The Dark Knight",                  "Action",     "EN", 2008, "PG-13"),
    21:  Movie(21, "Inception",                        "Sci-Fi",     "EN", 2010, "PG-13"),
    22:  Movie(22, "Parasite",                         "Thriller",   "KO", 2019, "R"),
    23:  Movie(23, "Interstellar",                     "Sci-Fi",     "EN", 2014, "PG-13"),
    24:  Movie(24, "The Shawshank Redemption",         "Drama",      "EN", 1994, "R"),
    25:  Movie(25, "Pulp Fiction",                     "Crime",      "EN", 1994, "R"),
    26:  Movie(26, "Fight Club",                       "Drama",      "EN", 1999, "R"),
    27:  Movie(27, "The Matrix",                       "Sci-Fi",     "EN", 1999, "R"),
    28:  Movie(28, "Goodfellas",                       "Crime",      "EN", 1990, "R"),
    29:  Movie(29, "Forrest Gump",                     "Drama",      "EN", 1994, "PG-13"),
    30:  Movie(30, "The Silence of the Lambs",         "Thriller",   "EN", 1991, "R"),
    31:  Movie(31, "Schindler's List",                 "Drama",      "EN", 1993, "R"),
    32:  Movie(32, "The Godfather",                    "Crime",      "EN", 1972, "R"),
    33:  Movie(33, "12 Angry Men",                     "Drama",      "EN", 1957, "NR"),
    34:  Movie(34, "The Lord of the Rings",            "Fantasy",    "EN", 2001, "PG-13"),
    35:  Movie(35, "Avengers: Endgame",                "Action",     "EN", 2019, "PG-13"),
    36:  Movie(36, "Spider-Man: No Way Home",          "Action",     "EN", 2021, "PG-13"),
    37:  Movie(37, "Get Out",                          "Horror",     "EN", 2017, "R"),
    38:  Movie(38, "Us",                               "Horror",     "EN", 2019, "R"),
    39:  Movie(39, "Midsommar",                        "Horror",     "EN", 2019, "R"),
    40:  Movie(40, "Hereditary",                       "Horror",     "EN", 2018, "R"),
    41:  Movie(41, "La La Land",                       "Romance",    "EN", 2016, "PG-13"),
    42:  Movie(42, "Marriage Story",                   "Drama",      "EN", 2019, "R"),
    43:  Movie(43, "Roma",                             "Drama",      "ES", 2018, "R"),
    44:  Movie(44, "The Power of the Dog",             "Drama",      "EN", 2021, "R"),
    45:  Movie(45, "Dune",                             "Sci-Fi",     "EN", 2021, "PG-13"),
    46:  Movie(46, "Tenet",                            "Action",     "EN", 2020, "PG-13"),
    47:  Movie(47, "1917",                             "War",        "EN", 2019, "R"),
    48:  Movie(48, "Jojo Rabbit",                      "Comedy",     "EN", 2019, "PG-13"),
    49:  Movie(49, "Knives Out",                       "Mystery",    "EN", 2019, "PG-13"),
    50:  Movie(50, "Glass Onion",                      "Mystery",    "EN", 2022, "PG-13"),
    51:  Movie(51, "Bird Box",                         "Horror",     "EN", 2018, "R"),
    52:  Movie(52, "Extraction",                       "Action",     "EN", 2020, "R"),
    53:  Movie(53, "The Old Guard",                    "Action",     "EN", 2020, "R"),
    54:  Movie(54, "Red Notice",                       "Action",     "EN", 2021, "PG-13"),
    55:  Movie(55, "The Gray Man",                     "Action",     "EN", 2022, "PG-13"),
    56:  Movie(56, "Enola Holmes",                     "Mystery",    "EN", 2020, "PG-13"),
    57:  Movie(57, "The Irishman",                     "Crime",      "EN", 2019, "R"),
    58:  Movie(58, "The Two Popes",                    "Drama",      "EN", 2019, "PG"),
    59:  Movie(59, "Mank",                             "Drama",      "EN", 2020, "R"),
    60:  Movie(60, "Don't Look Up",                    "Comedy",     "EN", 2021, "R"),
    61:  Movie(61, "Munich: The Edge of War",          "Thriller",   "EN", 2021, "PG-13"),
    62:  Movie(62, "The White Tiger",                  "Drama",      "HI", 2021, "R"),
    63:  Movie(63, "Ajeeb Daastaans",                  "Drama",      "HI", 2021, "TV-14"),
    64:  Movie(64, "Delhi Crime",                      "Thriller",   "HI", 2019, "TV-MA"),
    65:  Movie(65, "Scam 1992",                        "Drama",      "HI", 2020, "TV-14"),
    66:  Movie(66, "Mirzapur",                         "Crime",      "HI", 2018, "TV-MA"),
    67:  Movie(67, "Family Man",                       "Thriller",   "HI", 2019, "TV-14"),
    68:  Movie(68, "Panchayat",                        "Comedy",     "HI", 2020, "TV-PG"),
    69:  Movie(69, "RRR",                              "Action",     "TE", 2022, "NR"),
    70:  Movie(70, "Bahubali",                         "Epic",       "TE", 2015, "NR"),
    71:  Movie(71, "KGF Chapter 2",                    "Action",     "KN", 2022, "NR"),
    72:  Movie(72, "Pushpa",                           "Action",     "TE", 2021, "NR"),
    73:  Movie(73, "All Quiet on the Western Front",   "War",        "DE", 2022, "R"),
    74:  Movie(74, "The Zone of Interest",             "Drama",      "DE", 2023, "NR"),
    75:  Movie(75, "Triangle of Sadness",              "Comedy",     "EN", 2022, "R"),
    76:  Movie(76, "Everything Everywhere All at Once","Sci-Fi",     "EN", 2022, "R"),
    77:  Movie(77, "Tar",                              "Drama",      "EN", 2022, "R"),
    78:  Movie(78, "The Whale",                        "Drama",      "EN", 2022, "R"),
    79:  Movie(79, "Banshees of Inisherin",            "Drama",      "EN", 2022, "R"),
    80:  Movie(80, "Aftersun",                         "Drama",      "EN", 2022, "R"),
    81:  Movie(81, "Nope",                             "Sci-Fi",     "EN", 2022, "R"),
    82:  Movie(82, "X",                                "Horror",     "EN", 2022, "R"),
    83:  Movie(83, "Barbarian",                        "Horror",     "EN", 2022, "R"),
    84:  Movie(84, "The Menu",                         "Thriller",   "EN", 2022, "R"),
    85:  Movie(85, "See How They Run",                 "Mystery",    "EN", 2022, "PG-13"),
    86:  Movie(86, "Guillermo del Toro's Pinocchio",   "Animation",  "EN", 2022, "PG"),
    87:  Movie(87, "My Neighbor Totoro",               "Animation",  "JA", 1988, "G"),
    88:  Movie(88, "Spirited Away",                    "Animation",  "JA", 2001, "PG"),
    89:  Movie(89, "Princess Mononoke",                "Animation",  "JA", 1997, "PG-13"),
    90:  Movie(90, "Your Name",                        "Animation",  "JA", 2016, "PG"),
    91:  Movie(91, "Demon Slayer: Mugen Train",        "Animation",  "JA", 2020, "PG-13"),
    92:  Movie(92, "Jujutsu Kaisen 0",                 "Animation",  "JA", 2021, "PG-13"),
    93:  Movie(93, "Attack on Titan: The Final Season","Animation",  "JA", 2020, "TV-MA"),
    94:  Movie(94, "One Piece: Film Red",              "Animation",  "JA", 2022, "PG"),
    95:  Movie(95, "Cowboy Bebop: The Movie",          "Animation",  "JA", 2001, "R"),
    96:  Movie(96, "Oldboy",                           "Thriller",   "KO", 2003, "R"),
    97:  Movie(97, "Burning",                          "Mystery",    "KO", 2018, "NR"),
    98:  Movie(98, "Train to Busan",                   "Horror",     "KO", 2016, "NR"),
    99:  Movie(99, "A Tale of Two Sisters",            "Horror",     "KO", 2003, "R"),
    100: Movie(100,"Peninsula",                        "Action",     "KO", 2020, "NR"),
}

# Set of valid movie IDs — used by the validation stage
VALID_MOVIE_IDS: set = set(MOVIES_DB.keys())
