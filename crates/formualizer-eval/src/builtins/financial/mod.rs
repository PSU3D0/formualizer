//! Financial functions
//! Functions implemented: PMT, PV, FV, NPV, NPER, RATE, IPMT, PPMT, SLN, SYD, DB, DDB,
//! XNPV, XIRR, DOLLARDE, DOLLARFR, ACCRINT, ACCRINTM, PRICE, YIELD,
//! TBILLEQ, TBILLPRICE, TBILLYIELD, ISPMT, PDURATION, COUPPCD, COUPNCD, COUPNUM,
//! COUPDAYS, COUPDAYBS, COUPDAYSNC

mod bonds;
mod coupons;
mod depreciation;
mod tvm;

pub fn register_builtins() {
    bonds::register_builtins();
    coupons::register_builtins();
    tvm::register_builtins();
    depreciation::register_builtins();
}
