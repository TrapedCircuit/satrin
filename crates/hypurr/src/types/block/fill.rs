use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::types::common::Side;

pub type NodeFillEvent = (String, EventData);

// #[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
// pub enum Direction {
//     #[serde(rename = "Buy")]
//     Buy,
//     #[serde(rename = "Sell")]
//     Sell,
//     #[serde(rename = "Open Long")]
//     OpenLong,
//     #[serde(rename = "Open Short")]
//     OpenShort,
//     #[serde(rename = "Closed Long")]
//     ClosedLong,
//     #[serde(rename = "Closed Short")]
//     ClosedShort,
//     #[serde(rename = "Net Child Vaults")]
//     NetChildVaults,
// }

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct EventData {
    pub coin: String,
    pub px: BigDecimal,
    pub sz: BigDecimal,
    pub side: Side,
    pub time: i64,
    pub start_position: String,
    pub dir: String,
    pub closed_pnl: String,
    pub hash: String,
    pub oid: u64,
    pub crossed: bool,
    pub fee: BigDecimal,
    pub liquidation: Option<Liquidation>,
    pub tid: i64,
    pub cloid: Option<String>,
    pub fee_token: String,
    pub builder_fee: Option<BigDecimal>,
    pub builder: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct Liquidation {
    pub liquidated_user: String,
    pub mark_px: BigDecimal,
    pub method: String,
}

impl EventData {
    pub fn same_order(&self, other: &EventData) -> bool {
        self.tid == other.tid &&
            self.hash == other.hash &&
            self.coin == other.coin &&
            self.px == other.px &&
            self.sz == other.sz &&
            self.side != other.side &&
            self.crossed != other.crossed
    }
}

#[cfg(test)]
mod tests {
    use crate::types::block::HyperBlock;
    use std::str::FromStr;

    use super::*;

    #[test]
    fn test_deserialize_events() {
        let json = r#"
        {"local_time":"2025-07-21T04:00:43.752770637","block_time":"2025-07-21T03:59:14.416120050","block_number":669728003,"events":[["0x7717a7a245d9f950e586822b8c9b46863ed7bd7e",{"coin":"PAXG","px":"3358.0","sz":"0.006","side":"B","time":1753070354416,"startPosition":"40.691","dir":"Open Long","closedPnl":"0.0","hash":"0x6e06bb22536e18dbe4600427eb3d03010601019cd5d5d5c671f2de38448d865f","oid":117892424169,"crossed":false,"fee":"-0.000201","tid":736531985859812,"cloid":"0x11977c2adbd1ab1c94c52f1e53e9ed4d","feeToken":"USDC"}],["0x31ca8395cf837de08b24da3f660e77761dfb974b",{"coin":"PAXG","px":"3358.0","sz":"0.006","side":"A","time":1753070354416,"startPosition":"-3.175","dir":"Open Short","closedPnl":"0.0","hash":"0x6e06bb22536e18dbe4600427eb3d03010601019cd5d5d5c671f2de38448d865f","oid":117899034936,"crossed":true,"fee":"0.0","tid":736531985859812,"feeToken":"USDC"}]]}
        "#;
        let events: HyperBlock<NodeFillEvent> = HyperBlock::from_str(json).unwrap();
        println!("{events:?}");
    }

    #[test]
    fn test_deserialize_events_with_builder_fee() {
        let json = r#"
        {"local_time":"2025-09-22T05:48:37.979979139","block_time":"2025-09-22T05:48:37.863465355","block_number":738616243,"events":[["0x07b636b8a35b836d64445f2517d20be97d59b718",{"coin":"WLFI","px":"0.23016","sz":"629.0","side":"B","time":1758520117863,"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188783791,"crossed":true,"fee":"0.134925","builderFee":"0.072385","tid":413998043144008,"feeToken":"USDC","builder":"0xb84168cf3be63c6b8dad05ff5d755e97432ff80b","twapId":null}],["0x1c1c270b573d55b68b3d14722b5d5d401511bed0",{"coin":"WLFI","px":"0.23016","sz":"629.0","side":"A","time":1758520117863,"startPosition":"2514.0","dir":"Close Long","closedPnl":"0.054094","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188772947,"crossed":false,"fee":"-0.002895","tid":413998043144008,"cloid":"0x194a4619365012640b9a431f66d2b4b7","feeToken":"USDC","twapId":null}],["0x07b636b8a35b836d64445f2517d20be97d59b718",{"coin":"WLFI","px":"0.23022","sz":"869.0","side":"B","time":1758520117863,"startPosition":"629.0","dir":"Open Long","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188783791,"crossed":true,"fee":"0.186455","builderFee":"0.10003","tid":41249663988937,"feeToken":"USDC","builder":"0xb84168cf3be63c6b8dad05ff5d755e97432ff80b","twapId":null}],["0x1c1c270b573d55b68b3d14722b5d5d401511bed0",{"coin":"WLFI","px":"0.23022","sz":"869.0","side":"A","time":1758520117863,"startPosition":"1885.0","dir":"Close Long","closedPnl":"0.126874","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188731876,"crossed":false,"fee":"-0.004001","tid":41249663988937,"cloid":"0xc8b5de9ac0416772c8429a969c762edb","feeToken":"USDC","twapId":null}],["0x07b636b8a35b836d64445f2517d20be97d59b718",{"coin":"WLFI","px":"0.23023","sz":"3876.0","side":"B","time":1758520117863,"startPosition":"1498.0","dir":"Open Long","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188783791,"crossed":true,"fee":"0.831689","builderFee":"0.446185","tid":556641074363698,"feeToken":"USDC","builder":"0xb84168cf3be63c6b8dad05ff5d755e97432ff80b","twapId":null}],["0x223537ac9a856c31f4043e86ced86bb29f06653e",{"coin":"WLFI","px":"0.23023","sz":"3876.0","side":"A","time":1758520117863,"startPosition":"3084.0","dir":"Long > Short","closedPnl":"-2.966808","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188600723,"crossed":false,"fee":"-0.008923","tid":556641074363698,"cloid":"0x00000000000000000000000000c56f46","feeToken":"USDC","twapId":null}],["0x07b636b8a35b836d64445f2517d20be97d59b718",{"coin":"WLFI","px":"0.23025","sz":"106.0","side":"B","time":1758520117863,"startPosition":"5374.0","dir":"Open Long","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188783791,"crossed":true,"fee":"0.022745","builderFee":"0.012203","tid":723040494259892,"feeToken":"USDC","builder":"0xb84168cf3be63c6b8dad05ff5d755e97432ff80b","twapId":null}],["0xbcf0df79a8cf315e68eefd5e4a2685400b021396",{"coin":"WLFI","px":"0.23025","sz":"106.0","side":"A","time":1758520117863,"startPosition":"21953.0","dir":"Close Long","closedPnl":"-0.438098","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188381716,"crossed":false,"fee":"0.009614","builderFee":"0.006101","tid":723040494259892,"cloid":"0xba5ed11067f2cc08ba5ed10000ba5ed1","feeToken":"USDC","builder":"0x1924b8561eef20e70ede628a296175d358be80e5","twapId":null}],["0x07b636b8a35b836d64445f2517d20be97d59b718",{"coin":"WLFI","px":"0.23025","sz":"1037.0","side":"B","time":1758520117863,"startPosition":"5480.0","dir":"Open Long","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188783791,"crossed":true,"fee":"0.222532","builderFee":"0.119384","tid":616851364270166,"feeToken":"USDC","builder":"0xb84168cf3be63c6b8dad05ff5d755e97432ff80b","twapId":null}],["0xe2d2dbae54981833479038c70425e1e3ce6680ec",{"coin":"WLFI","px":"0.23025","sz":"1037.0","side":"A","time":1758520117863,"startPosition":"-559.0","dir":"Open Short","closedPnl":"0.0","hash":"0xd9e0dc8b43c514cddb5a042c0663b30201b50070dec8339f7da987de02c8eeb8","oid":170188751782,"crossed":false,"fee":"-0.002387","tid":616851364270166,"cloid":"0x20250922000000000000000000473935","feeToken":"USDC","twapId":null}]]}"#;

        let events: HyperBlock<NodeFillEvent> = HyperBlock::from_str(json).unwrap();
        println!("{events:?}");
    }

    #[test]
    fn test_deser() {
        let json = r#"{"local_time":"2025-10-15T04:21:24.233404510","block_time":"2025-10-15T04:21:24.083253749","block_number":763426308,"events":[["0xb4321b142b2a03ce20fcab2007ff6990b9acba93",{"coin":"STRK","px":"0.12652","sz":"132.4","side":"B","time":1760502084083,"startPosition":"-39636.9","dir":"Close Short","closedPnl":"-0.041044","hash":"0x7616dcf2eb1827527790042d80f60402019d00d8861b462419df8845aa1c013d","oid":200686742353,"crossed":false,"fee":"-0.000502","tid":278667824496811,"cloid":"0x0000000000000000de5c5df573f1e7d1","feeToken":"USDC","twapId":null}],["0x010461c14e146ac35fe42271bdc1134ee31c703a",{"coin":"STRK","px":"0.12652","sz":"132.4","side":"A","time":1760502084083,"startPosition":"186533.8","dir":"Close Long","closedPnl":"0.043692","hash":"0x7616dcf2eb1827527790042d80f60402019d00d8861b462419df8845aa1c013d","oid":200687906499,"crossed":true,"fee":"0.0","tid":278667824496811,"feeToken":"USDC","twapId":null}],["0x68c348638c826c13063c57de6cb34ee54b1fc8a3",{"coin":"ETH","px":"4103.5","sz":"0.0029","side":"B","time":1760502084083,"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0x72597f01eab4c02773d3042d80f6040201a700e785b7def916222a54a9b89a12","oid":200687906504,"crossed":true,"fee":"0.006449","builderFee":"0.001309","tid":198173264644781,"feeToken":"USDC","builder":"0x9ac9b96b2b3638df325b974075329e5cc59469e1","twapId":null}],["0xecb63caa47c7c4e77f60f1ce858cf28dc2b82b00",{"coin":"ETH","px":"4103.5","sz":"0.0029","side":"A","time":1760502084083,"startPosition":"-3566.1377","dir":"Open Short","closedPnl":"0.0","hash":"0x72597f01eab4c02773d3042d80f6040201a700e785b7def916222a54a9b89a12","oid":200687800356,"crossed":false,"fee":"-0.000357","tid":198173264644781,"cloid":"0x1011941ff9b724c9b211462737552aa1","feeToken":"USDC","twapId":null}],["0x4d0976dabd56385d1b54867724c64159aef12bc4",{"coin":"BOME","px":"0.001195","sz":"15070.0","side":"B","time":1760502084083,"startPosition":"-2708909.0","dir":"Close Short","closedPnl":"-0.01507","hash":"0x252cf59d044602a326a6042d80f6040201a800829f492175c8f5a0efc349dc8d","oid":200687742704,"crossed":false,"fee":"-0.00018","tid":958092794096356,"cloid":"0x20251015000000000000000000285286","feeToken":"USDC","twapId":null}],["0x010461c14e146ac35fe42271bdc1134ee31c703a",{"coin":"BOME","px":"0.001195","sz":"15070.0","side":"A","time":1760502084083,"startPosition":"-10837854.0","dir":"Open Short","closedPnl":"0.0","hash":"0x252cf59d044602a326a6042d80f6040201a800829f492175c8f5a0efc349dc8d","oid":200687906505,"crossed":true,"fee":"0.0","tid":958092794096356,"feeToken":"USDC","twapId":null}]]}"#;

        let events: HyperBlock<NodeFillEvent> = HyperBlock::from_str(json).unwrap();
        println!("{events:#?}");
    }
}
