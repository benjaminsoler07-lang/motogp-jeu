"""Season-specific rider metadata, independent of the scoring identity."""
COUNTRIES = {
    "AR":"Argentine","AU":"Australie","AT":"Autriche","BE":"Belgique","BR":"Brésil",
    "CA":"Canada","CN":"Chine","CZ":"Tchéquie","DK":"Danemark","FI":"Finlande",
    "FR":"France","DE":"Allemagne","GB":"Royaume-Uni","GR":"Grèce","HU":"Hongrie",
    "ID":"Indonésie","IN":"Inde","IE":"Irlande","IT":"Italie","JP":"Japon",
    "KR":"Corée du Sud","MY":"Malaisie","MX":"Mexique","NL":"Pays-Bas","NO":"Norvège",
    "NZ":"Nouvelle-Zélande","PH":"Philippines","PL":"Pologne","PT":"Portugal",
    "QA":"Qatar","RO":"Roumanie","RU":"Russie","SA":"Arabie saoudite","SM":"Saint-Marin",
    "SK":"Slovaquie","SI":"Slovénie","ZA":"Afrique du Sud","ES":"Espagne","SE":"Suède",
    "CH":"Suisse","TH":"Thaïlande","TR":"Turquie","UA":"Ukraine","US":"États-Unis",
    "VN":"Vietnam","AE":"Émirats arabes unis","CO":"Colombie","CL":"Chili","PE":"Pérou",
    "VE":"Venezuela","EC":"Équateur","UY":"Uruguay","TW":"Taïwan","SG":"Singapour",
    "MC":"Monaco","IL":"Israël","IS":"Islande","HR":"Croatie","BG":"Bulgarie",
    "RS":"Serbie","LT":"Lituanie","LV":"Lettonie","EE":"Estonie","KZ":"Kazakhstan"
}
ISO_CODES = set(("AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW").split())
COUNTRY_OPTIONS = [(c, COUNTRIES.get(c, c)) for c in sorted(ISO_CODES, key=lambda x: COUNTRIES.get(x,x).casefold())]
ALIASES = {"FRA":"FR","ESP":"ES","ITA":"IT","GER":"DE","DEU":"DE","GBR":"GB","UK":"GB",
           "AUS":"AU","JPN":"JP","BRA":"BR","RSA":"ZA","ZAF":"ZA","TUR":"TR","THA":"TH",
           "USA":"US","POR":"PT","PRT":"PT","NED":"NL","NLD":"NL","SUI":"CH","CHE":"CH",
           "ARG":"AR","BEL":"BE","CZE":"CZ","AUT":"AT","DEN":"DK","DNK":"DK",
           "FIN":"FI","SWE":"SE","NOR":"NO","NZL":"NZ","CAN":"CA","MEX":"MX","IDN":"ID",
           "INA":"ID","MAS":"MY","MYS":"MY","CHN":"CN","IND":"IN","SMR":"SM"}
def country_code(value):
    if isinstance(value, dict):
        for key in ("iso2","iso_2","alpha2","code","iso","iso3","iso_3","acronym","name"):
            code = country_code(value.get(key))
            if code:
                return code
        return ""
    raw = str(value or "").strip().upper()
    if raw in ISO_CODES:
        return raw
    if raw in ALIASES:
        return ALIASES[raw]
    return next((c for c,n in COUNTRIES.items() if n.upper()==raw), "")

def flag(code):
    return "".join(chr(0x1F1E6 + ord(c)-ord("A")) for c in code) if code in ISO_CODES else ""
