from dataclasses import dataclass, field
from typing import Dict


@dataclass
class User:
    """
    Represents a subscriber in the system.

    Attributes:
        user_id:      Unique numeric identifier.
        name:         Display name of the member.
        country:      ISO 3166-1 alpha-2 country code (e.g., "US", "IN").
        subscription: Subscription tier (standard, premium, basic).
        email:        Email address.
    """
    user_id: int
    name: str
    country: str
    subscription: str
    email: str

    def to_dict(self) -> dict:
        """Serialize to dict for embedding in enriched event payloads."""
        return {
            "userId":       self.user_id,
            "name":         self.name,
            "country":      self.country,
            "subscription": self.subscription,
        }


# In-memory user database — 50 diverse users
USERS_DB: Dict[int, User] = {
    1:  User(1,  "Alice Johnson",     "US", "premium",  "alice.johnson@email.com"),
    2:  User(2,  "Bob Martinez",      "MX", "standard", "bob.martinez@email.com"),
    3:  User(3,  "Priya Sharma",      "IN", "premium",  "priya.sharma@email.com"),
    4:  User(4,  "Liam O'Brien",      "IE", "basic",    "liam.obrien@email.com"),
    5:  User(5,  "Fatima Al-Hassan",  "AE", "premium",  "fatima.hassan@email.com"),
    6:  User(6,  "Carlos Silva",      "BR", "standard", "carlos.silva@email.com"),
    7:  User(7,  "Yuki Tanaka",       "JP", "premium",  "yuki.tanaka@email.com"),
    8:  User(8,  "Amara Osei",        "GH", "basic",    "amara.osei@email.com"),
    9:  User(9,  "Sophie Dubois",     "FR", "premium",  "sophie.dubois@email.com"),
    10: User(10, "Mohammed Khalid",   "SA", "standard", "mohammed.khalid@email.com"),
    11: User(11, "Emma Wilson",       "GB", "premium",  "emma.wilson@email.com"),
    12: User(12, "Diego Hernandez",   "AR", "basic",    "diego.hernandez@email.com"),
    13: User(13, "Mei Chen",          "CN", "premium",  "mei.chen@email.com"),
    14: User(14, "Raj Patel",         "IN", "standard", "raj.patel@email.com"),
    15: User(15, "Anna Kowalski",     "PL", "premium",  "anna.kowalski@email.com"),
    16: User(16, "James Kim",         "KR", "basic",    "james.kim@email.com"),
    17: User(17, "Giulia Rossi",      "IT", "premium",  "giulia.rossi@email.com"),
    18: User(18, "Ahmed Hassan",      "EG", "standard", "ahmed.hassan@email.com"),
    19: User(19, "Sara Lindqvist",    "SE", "premium",  "sara.lindqvist@email.com"),
    20: User(20, "David Muller",      "DE", "basic",    "david.muller@email.com"),
    21: User(21, "Natalia Petrov",    "RU", "premium",  "natalia.petrov@email.com"),
    22: User(22, "Samuel Adeyemi",    "NG", "standard", "samuel.adeyemi@email.com"),
    23: User(23, "Isabella Garcia",   "ES", "premium",  "isabella.garcia@email.com"),
    24: User(24, "Chen Wei",          "TW", "basic",    "chen.wei@email.com"),
    25: User(25, "Fatou Diallo",      "SN", "standard", "fatou.diallo@email.com"),
    26: User(26, "Thomas Anderson",   "US", "premium",  "thomas.anderson@email.com"),
    27: User(27, "Aisha Nwosu",       "NG", "premium",  "aisha.nwosu@email.com"),
    28: User(28, "Lucas Petit",       "FR", "basic",    "lucas.petit@email.com"),
    29: User(29, "Kavya Nair",        "IN", "premium",  "kavya.nair@email.com"),
    30: User(30, "Hiroshi Yamamoto",  "JP", "standard", "hiroshi.yamamoto@email.com"),
    31: User(31, "Valentina Lopez",   "CO", "premium",  "valentina.lopez@email.com"),
    32: User(32, "Michael Brown",     "US", "basic",    "michael.brown@email.com"),
    33: User(33, "Zara Ahmed",        "PK", "premium",  "zara.ahmed@email.com"),
    34: User(34, "Felix Wagner",      "DE", "standard", "felix.wagner@email.com"),
    35: User(35, "Amara Diaw",        "ML", "basic",    "amara.diaw@email.com"),
    36: User(36, "Olivia Thompson",   "AU", "premium",  "olivia.thompson@email.com"),
    37: User(37, "Park Ji-ho",        "KR", "premium",  "park.jiho@email.com"),
    38: User(38, "Maria Santos",      "PT", "standard", "maria.santos@email.com"),
    39: User(39, "Arjun Mehta",       "IN", "basic",    "arjun.mehta@email.com"),
    40: User(40, "Elena Popescu",     "RO", "premium",  "elena.popescu@email.com"),
    41: User(41, "Jonathan Clarke",   "CA", "standard", "jonathan.clarke@email.com"),
    42: User(42, "Leila Mousavi",     "IR", "premium",  "leila.mousavi@email.com"),
    43: User(43, "Ahmed Al-Rashid",   "IQ", "basic",    "ahmed.rashid@email.com"),
    44: User(44, "Sun Li",            "CN", "premium",  "sun.li@email.com"),
    45: User(45, "Rosa Flores",       "MX", "standard", "rosa.flores@email.com"),
    46: User(46, "Erik Svensson",     "NO", "premium",  "erik.svensson@email.com"),
    47: User(47, "Bongani Dlamini",   "ZA", "basic",    "bongani.dlamini@email.com"),
    48: User(48, "Chidi Eze",         "NG", "premium",  "chidi.eze@email.com"),
    49: User(49, "Ananya Roy",        "IN", "standard", "ananya.roy@email.com"),
    50: User(50, "Noah Williams",     "US", "premium",  "noah.williams@email.com"),
}

# Set of valid user IDs — used by the validation stage
VALID_USER_IDS: set = set(USERS_DB.keys())
